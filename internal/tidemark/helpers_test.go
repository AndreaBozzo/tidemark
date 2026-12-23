package tidemark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	cliBuildOnce sync.Once
	cliDir       string
	cliPath      string
	cliBuildErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if cliDir != "" {
		_ = os.RemoveAll(cliDir)
	}
	os.Exit(code)
}

func tidemarkBinary(t *testing.T) string {
	t.Helper()
	cliBuildOnce.Do(func() {
		cliDir, cliBuildErr = os.MkdirTemp("", "tidemark-cli-")
		if cliBuildErr != nil {
			return
		}
		name := "tidemark"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		cliPath = filepath.Join(cliDir, name)
		cmd := exec.Command("go", "build", "-o", cliPath, "../../cmd/tidemark")
		if out, err := cmd.CombinedOutput(); err != nil {
			cliBuildErr = fmt.Errorf("build tidemark CLI: %w\n%s", err, out)
		}
	})
	must(t, cliBuildErr)
	return cliPath
}

func newMemoryFixture(t *testing.T, timeout time.Duration) fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	cat, err := labCatalog()
	must(t, err)
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	ident := table.Identifier{"test_" + id, "messages"}
	must(t, cat.CreateNamespace(ctx, ident[:1], nil))
	_, err = cat.CreateTable(ctx, ident, Schema)
	must(t, err)
	conn, err := nats.Connect(lab.NATSURL(), nats.Timeout(3*time.Second))
	must(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	must(t, err)
	name := "TM_" + id
	topic := "tm." + id
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{topic + ".>"}, Retention: jetstream.LimitsPolicy,
		Storage: jetstream.MemoryStorage, MaxMsgs: -1,
	})
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := js.DeleteStream(ctx, name); err != nil {
			t.Error(err)
		}
	})
	return fixture{t, ctx, cat, ident, js, stream, topic, name,
		RunOptions{Filter: ">", Drain: true, Limits: Limits{Rows: 2, Bytes: 4096, Age: 100 * time.Millisecond}}}
}

func (f fixture) openCatalog(catalogURL string) *rest.Catalog {
	f.t.Helper()
	cfg := lab.Defaults()
	if catalogURL != "" {
		cfg = cfg.WithCatalogURL(catalogURL)
	}
	cat, err := cfg.Open(f.ctx)
	must(f.t, err)
	return cat
}

type runningCLI struct {
	cmd    *exec.Cmd
	stdout *bytes.Buffer
	stderr *bytes.Buffer
	done   chan struct{}
	err    error
}

func (f fixture) startCLI(proxyPort string, extraArgs ...string) *runningCLI {
	f.t.Helper()
	return f.startCommand(proxyPort, append([]string{
		"run",
		"-stream", f.name,
		"-namespace", f.ident[0],
		"-table", f.ident[1],
		"-nats", lab.NATSURL(),
	}, extraArgs...)...)
}

func (f fixture) startCommand(proxyPort string, args ...string) *runningCLI {
	f.t.Helper()
	cmd := exec.Command(tidemarkBinary(f.t), args...)
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if proxyPort != "" && strings.HasPrefix(kv, "LAKEKEEPER_PORT=") {
			continue
		}
		env = append(env, kv)
	}
	if proxyPort != "" {
		env = append(env, "LAKEKEEPER_PORT="+proxyPort)
	}
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	must(f.t, cmd.Start())
	proc := &runningCLI{
		cmd:    cmd,
		stdout: &stdout,
		stderr: &stderr,
		done:   make(chan struct{}),
	}
	go func() {
		proc.err = cmd.Wait()
		close(proc.done)
	}()
	f.t.Cleanup(func() {
		select {
		case <-proc.done:
		default:
			_ = cmd.Process.Kill()
			<-proc.done
		}
	})
	return proc
}

func (p *runningCLI) kill(t *testing.T) error {
	t.Helper()
	must(t, p.cmd.Process.Kill())
	return p.wait(t, 10*time.Second)
}

func (p *runningCLI) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.done:
		return p.err
	case <-timer.C:
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("tidemark CLI did not exit within %v\nstdout: %s\nstderr: %s", timeout, p.stdout.String(), p.stderr.String())
		return nil
	}
}

func (f fixture) runCLIDrain(proxyPort string, extraArgs ...string) {
	f.t.Helper()
	args := append([]string{"-drain"}, extraArgs...)
	proc := f.startCLI(proxyPort, args...)
	if err := proc.wait(f.t, 30*time.Second); err != nil {
		f.t.Fatalf("tidemark run -drain failed: %v\nstdout: %s\nstderr: %s", err, proc.stdout.String(), proc.stderr.String())
	}
}

func (f fixture) runCLIVerify() Verification {
	f.t.Helper()
	bin := tidemarkBinary(f.t)
	cmd := exec.CommandContext(f.ctx, bin,
		"verify",
		"-stream", f.name,
		"-namespace", f.ident[0],
		"-table", f.ident[1],
		"-nats", lab.NATSURL(),
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		f.t.Fatalf("tidemark verify failed: %v\nstdout: %s\nstderr: %s", err, out, stderr.String())
	}
	var v Verification
	must(f.t, json.Unmarshal(out, &v))
	return v
}

func stagingRefs(tbl *table.Table) map[string]int64 {
	refs := make(map[string]int64)
	for name, ref := range tbl.Metadata().Refs() {
		if strings.HasPrefix(name, "tidemark-stage-") {
			refs[name] = ref.SnapshotID
		}
	}
	return refs
}

func mainAncestry(tbl *table.Table) map[int64]bool {
	ancestors := make(map[int64]bool)
	cur := tbl.CurrentSnapshot()
	for cur != nil {
		ancestors[cur.SnapshotID] = true
		if cur.ParentSnapshotID == nil {
			break
		}
		cur = tbl.SnapshotByID(*cur.ParentSnapshotID)
	}
	return ancestors
}

func snapshotLogIDs(tbl *table.Table) map[int64]bool {
	ids := make(map[int64]bool)
	for entry := range tbl.Metadata().SnapshotLogs() {
		ids[entry.SnapshotID] = true
	}
	return ids
}

func scanMainSeqs(ctx context.Context, tbl *table.Table) ([]int64, error) {
	if tbl.CurrentSnapshot() == nil {
		return nil, nil
	}
	_, records, err := tbl.Scan(
		table.WithSnapshotID(tbl.CurrentSnapshot().SnapshotID),
		table.WithSelectedFields("stream_seq"),
	).ToArrowRecords(ctx)
	if err != nil {
		return nil, err
	}
	var seqs []int64
	for rec, err := range records {
		if err != nil {
			return nil, err
		}
		col := rec.Column(0).(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			seqs = append(seqs, col.Value(i))
		}
		rec.Release()
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs, nil
}
