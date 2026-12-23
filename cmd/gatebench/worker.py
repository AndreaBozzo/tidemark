"""Check Arrow batches with dataprof: one length-prefixed IPC stream in, one JSON reply out."""

import json
import struct
import sys
import time

import dataprof
import psutil
import pyarrow as pa

ARGUMENTS = {
    # Only what the rules below read.
    "lean": {"metrics": ["statistics"]},
    # Everything dataprof computes by default.
    "full": {},
}
RULES = {
    "min_rows": 1,
    "max_null_percentage": {"order_id": 0.0, "amount": 1.0, "coupon": 95.0},
    "min_value": {"amount": 0.0, "quantity": 1},
    "max_value": {"quantity": 100},
    "unique_columns": ["order_id"],
}


def read_exact(size: int) -> bytes:
    data = sys.stdin.buffer.read(size)
    if len(data) != size:
        raise EOFError(f"expected {size} bytes, got {len(data)}")
    return data


def main() -> None:
    arguments = ARGUMENTS[sys.argv[1]]
    process = psutil.Process()
    print(f"dataprof {dataprof.__version__} at {dataprof.__file__}, pyarrow {pa.__version__}, "
          f"Python {sys.version.split()[0]}", file=sys.stderr, flush=True)
    while size := struct.unpack(">Q", read_exact(8))[0]:
        body = read_exact(size)
        start = time.perf_counter()
        table = pa.ipc.open_stream(body).read_all()
        read = time.perf_counter()
        report = dataprof.profile(table, name="batch", **arguments)
        profiled = time.perf_counter()
        result = report.check(**RULES)
        done = time.perf_counter()
        reply = json.dumps({
            "rows": report.rows,
            "verdict": result.verdict,
            "failed": [f"{c.code}:{c.column}" for c in result.violations],
            "unevaluated": [f"{c.code}:{c.column}" for c in result.unevaluated],
            "read_ms": (read - start) * 1000,
            "profile_ms": (profiled - read) * 1000,
            "check_ms": (done - profiled) * 1000,
            "rss_mb": process.memory_info().rss / 2**20,
        }).encode()
        sys.stdout.buffer.write(struct.pack(">Q", len(reply)) + reply)
        sys.stdout.buffer.flush()


main()
