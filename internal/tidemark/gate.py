"""Judge batches of orders against a dataprof policy.

Frames are an 8-byte big-endian length and a body. The first is the policy
file, the next two are one-row batches the policy must be able to decide, and
every later one is a batch. Batches are Arrow IPC streams. The answers are JSON:
one for the start-up, then one per batch.

The argument is the time limit in seconds for one batch. This process ends itself
when it is exceeded: the writer can only kill uv, which leaves its child running.
"""

import faulthandler
import json
import pathlib
import struct
import sys
import tempfile

import dataprof
import pyarrow as pa

# Rules about non-null values. A column without any cannot break them, though
# dataprof reports them as not evaluated.
VALUE_RULES = {
    "min_value",
    "max_value",
    "max_invalid_percentage",
    "max_invalid_count",
    "max_date_age",
    "max_date_gap",
    "column_type",
}


def receive() -> bytes | None:
    header = sys.stdin.buffer.read(8)
    if not header:
        return None
    size = struct.unpack(">Q", header)[0]
    body = sys.stdin.buffer.read(size)
    if len(body) != size:
        return None  # the writer is gone
    return body


def send(answer: dict) -> None:
    body = json.dumps(answer).encode()
    sys.stdout.buffer.write(struct.pack(">Q", len(body)) + body)
    sys.stdout.buffer.flush()


def name(check: dataprof.QualityCheck) -> str:
    columns = check.column or ", ".join((check.key or {}).get("columns", [])) or check.dimension
    return f"{check.code} on {columns}" if columns else check.code


def judge(policy: str | dict, table: pa.Table, groups: list[list[str]]) -> dict:
    report = dataprof.profile(
        table,
        name="batch",
        unique_keys=groups or None,
        duplicate_rows_exact_limit=table.num_rows,
    )
    if report.rows != table.num_rows:
        raise RuntimeError(f"dataprof read {report.rows} of {table.num_rows} rows")
    result = report.check(policy=policy)
    undecided = [
        f"{name(check)}: {check.message}"
        for check in result.unevaluated
        if not (
            check.code in VALUE_RULES
            and check.column in table.column_names
            and table.column(check.column).null_count == table.num_rows
        )
    ]
    failed = [
        f"{name(check)}: observed {check.observed}, "
        f"expected {check.expected.get('comparison')} {check.expected.get('value')}"
        for check in result.violations
    ]
    small = any(check.code == "min_rows" for check in result.violations)
    return {"rows": report.rows, "failed": failed, "undecided": undecided, "small": small}


def batch() -> pa.Table | None:
    body = receive()
    return None if body is None else pa.ipc.open_stream(body).read_all()


def start() -> tuple[dict, list[list[str]]]:
    raw = receive() or b""
    # Only a file goes through the loader that refuses a repeated key.
    with tempfile.TemporaryDirectory(prefix="tidemark-") as folder:
        path = pathlib.Path(folder, "policy.json")
        path.write_bytes(raw)
        probes = [batch(), batch()]
        dataprof.profile(probes[0], name="probe").check(policy=path)
    policy = json.loads(raw.decode("utf-8-sig"))
    groups = [entry for entry in policy.get("unique_columns", []) if isinstance(entry, list)]
    for probe in probes:
        answer = judge(policy, probe, groups)
        if answer["undecided"]:
            raise ValueError("cannot be decided on a one-row batch: " + "; ".join(answer["undecided"]))
        if answer["small"]:
            raise ValueError("min_rows above 1 would reject every small batch")
    return policy, groups


def main() -> None:
    try:
        policy, groups = start()
    except ValueError as error:
        send({"refused": str(error)})
        return
    send({"dataprof": dataprof.__version__})
    while (table := batch()) is not None:
        faulthandler.dump_traceback_later(float(sys.argv[1]), exit=True)
        send(judge(policy, table, groups))
        faulthandler.cancel_dump_traceback_later()


main()
