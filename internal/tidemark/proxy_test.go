package tidemark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/AndreaBozzo/tidemark/internal/lab"
)

type fault int

const (
	passThrough fault = iota
	gatewayTimeout
	dropConnection
	dropWithKeepAlive
	holdResponse
	timeoutBeforeForward
	dropBeforeForward
	dropWithKeepAliveBeforeForward
	holdBeforeForward
	blockAfterMainAck
)

const timeoutBody = `{"error":{"code":504,"type":"GatewayTimeout","message":"proxy withheld the commit response"}}`

var errDropResponse = errors.New("test proxy drops response")

func isTablePath(path string) bool {
	return strings.Contains(path, "/tables/") || strings.HasSuffix(path, "/transactions/commit")
}

type commitUpdate struct {
	Action     string `json:"action"`
	Ref        string `json:"ref-name"`
	SnapshotID int64  `json:"snapshot-id"`
}

type recordedCommit struct {
	IsMain      bool
	Status      int
	Key         string
	StagedRefs  []string
	RemovedRefs []string
	MainSnapID  int64
	Preempted   bool
}

type savedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

type commitProxy struct {
	target     *url.URL
	catalogURL string
	port       string

	applied    chan struct{}
	held       chan struct{}
	afterAck   chan struct{}
	preemptedC chan struct{}
	release    chan struct{}
	shutdown   chan struct{}

	appliedOnce   sync.Once
	heldOnce      sync.Once
	afterAckOnce  sync.Once
	preemptedOnce sync.Once
	releaseOnce   sync.Once
	shutdownOnce  sync.Once

	beforeMainForward func(req *http.Request, body []byte)

	mu        sync.Mutex
	statuses  []int
	keys      []string
	commits   []recordedCommit
	preempted bool
	ackedMain bool
	saved     *savedRequest
}

type proxyOption func(*commitProxy)

func withBeforeMainForward(fn func(req *http.Request, body []byte)) proxyOption {
	return func(p *commitProxy) { p.beforeMainForward = fn }
}

func newCommitProxy(t *testing.T, mode fault, opts ...proxyOption) *commitProxy {
	t.Helper()
	target, err := url.Parse(lab.Defaults().CatalogURL())
	must(t, err)
	p := &commitProxy{
		target:     target,
		applied:    make(chan struct{}),
		held:       make(chan struct{}),
		afterAck:   make(chan struct{}),
		preemptedC: make(chan struct{}),
		release:    make(chan struct{}),
		shutdown:   make(chan struct{}),
	}
	for _, opt := range opts {
		opt(p)
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.Out.URL.Scheme = target.Scheme
			req.Out.URL.Host = target.Host
			// Lakekeeper constructs the /v1/config URI override from Host.
			req.Out.Host = req.In.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			if mode == dropConnection || mode == dropBeforeForward {
				// Expose EOF to the caller. With keep-alive, net/http can replay
				// the keyed POST after losing the response on a reused connection.
				resp.Header.Set("Connection", "close")
			}
			if resp.Request.Method != http.MethodPost || !isTablePath(resp.Request.URL.Path) {
				return nil
			}
			isMain := resp.Request.Header.Get("X-Lab-Main-Commit") == "yes"
			var stagedRefs, removedRefs []string
			if v := resp.Request.Header.Get("X-Lab-Staged-Refs"); v != "" {
				stagedRefs = strings.Split(v, ",")
			}
			if v := resp.Request.Header.Get("X-Lab-Removed-Refs"); v != "" {
				removedRefs = strings.Split(v, ",")
			}
			var snapID int64
			if v := resp.Request.Header.Get("X-Lab-Main-Snap"); v != "" {
				_, _ = fmt.Sscanf(v, "%d", &snapID)
			}
			p.mu.Lock()
			p.commits = append(p.commits, recordedCommit{
				IsMain:      isMain,
				Status:      resp.StatusCode,
				Key:         resp.Request.Header.Get("Idempotency-Key"),
				StagedRefs:  stagedRefs,
				RemovedRefs: removedRefs,
				MainSnapID:  snapID,
			})
			firstMain := false
			if isMain {
				p.statuses = append(p.statuses, resp.StatusCode)
				p.keys = append(p.keys, resp.Request.Header.Get("Idempotency-Key"))
				firstMain = len(p.statuses) == 1
				if resp.StatusCode == http.StatusOK && mode == blockAfterMainAck {
					p.ackedMain = true
				}
			}
			p.mu.Unlock()
			if !isMain || !firstMain || resp.StatusCode != http.StatusOK {
				return nil
			}
			switch mode {
			case gatewayTimeout, dropConnection, dropWithKeepAlive, holdResponse:
			default:
				return nil
			}
			// Read and close the upstream response before signalling application.
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				return err
			}
			_ = resp.Body.Close()
			p.appliedOnce.Do(func() { close(p.applied) })
			switch mode {
			case gatewayTimeout:
				resp.StatusCode = http.StatusGatewayTimeout
				resp.Status = "504 Gateway Timeout"
				resp.Header = http.Header{"Content-Type": {"application/json"}}
				resp.ContentLength = int64(len(timeoutBody))
				resp.Body = io.NopCloser(strings.NewReader(timeoutBody))
				return nil
			case holdResponse:
				select {
				case <-resp.Request.Context().Done():
				case <-p.release:
				case <-p.shutdown:
				}
				return errDropResponse
			default:
				return errDropResponse
			}
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(err, errDropResponse) {
				panic(http.ErrAbortHandler)
			}
			http.Error(w, err.Error(), http.StatusBadGateway)
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if mode == blockAfterMainAck && isTablePath(req.URL.Path) {
			p.mu.Lock()
			acked := p.ackedMain
			p.mu.Unlock()
			if acked {
				p.afterAckOnce.Do(func() { close(p.afterAck) })
				select {
				case <-req.Context().Done():
				case <-p.release:
				case <-p.shutdown:
				}
				panic(http.ErrAbortHandler)
			}
		}
		if req.Method == http.MethodPost && isTablePath(req.URL.Path) {
			body, err := io.ReadAll(req.Body)
			_ = req.Body.Close()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var payload struct {
				Updates []commitUpdate `json:"updates"`
				Changes []struct {
					Updates []commitUpdate `json:"updates"`
				} `json:"table-changes"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for _, c := range payload.Changes {
				payload.Updates = append(payload.Updates, c.Updates...)
			}
			var isMain bool
			var mainSnapID int64
			var stagedRefs, removedRefs []string
			for _, u := range payload.Updates {
				if u.Action == "set-snapshot-ref" && u.Ref == "main" {
					isMain = true
					mainSnapID = u.SnapshotID
				}
				if u.Action == "set-snapshot-ref" && strings.HasPrefix(u.Ref, "tidemark-stage-") {
					stagedRefs = append(stagedRefs, u.Ref)
				}
				if u.Action == "remove-snapshot-ref" {
					removedRefs = append(removedRefs, u.Ref)
				}
			}
			if len(stagedRefs) > 0 {
				req.Header.Set("X-Lab-Staged-Refs", strings.Join(stagedRefs, ","))
			}
			if len(removedRefs) > 0 {
				req.Header.Set("X-Lab-Removed-Refs", strings.Join(removedRefs, ","))
			}
			if isMain {
				req.Header.Set("X-Lab-Main-Commit", "yes")
				req.Header.Set("X-Lab-Main-Snap", fmt.Sprintf("%d", mainSnapID))
				if p.beforeMainForward != nil {
					p.beforeMainForward(req, body)
				}
				switch mode {
				case timeoutBeforeForward, dropBeforeForward, dropWithKeepAliveBeforeForward, holdBeforeForward:
					p.mu.Lock()
					first := !p.preempted
					if first {
						p.preempted = true
						p.commits = append(p.commits, recordedCommit{
							IsMain:      true,
							Key:         req.Header.Get("Idempotency-Key"),
							StagedRefs:  stagedRefs,
							RemovedRefs: removedRefs,
							MainSnapID:  mainSnapID,
							Preempted:   true,
						})
						if mode == holdBeforeForward {
							p.saved = &savedRequest{
								Method: req.Method,
								Path:   req.URL.Path,
								Query:  req.URL.RawQuery,
								Header: req.Header.Clone(),
								Body:   bytes.Clone(body),
							}
						}
					}
					p.mu.Unlock()
					if first {
						p.preemptedOnce.Do(func() { close(p.preemptedC) })
						switch mode {
						case timeoutBeforeForward:
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusGatewayTimeout)
							_, _ = io.WriteString(w, timeoutBody)
							return
						case dropBeforeForward, dropWithKeepAliveBeforeForward:
							panic(http.ErrAbortHandler)
						case holdBeforeForward:
							p.heldOnce.Do(func() { close(p.held) })
							select {
							case <-req.Context().Done():
							case <-p.release:
							case <-p.shutdown:
							}
							panic(http.ErrAbortHandler)
						}
					}
				}
			}
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
		proxy.ServeHTTP(w, req)
	}))
	t.Cleanup(func() {
		p.shutdownOnce.Do(func() { close(p.shutdown) })
		server.CloseClientConnections()
		server.Close()
	})
	parsed, err := url.Parse(server.URL)
	must(t, err)
	p.port = parsed.Port()
	p.catalogURL = server.URL + target.Path
	return p
}

func (p *commitProxy) releaseHold() {
	p.releaseOnce.Do(func() { close(p.release) })
}

func (p *commitProxy) forwardSaved(ctx context.Context) (int, error) {
	p.mu.Lock()
	saved := p.saved
	p.mu.Unlock()
	if saved == nil {
		return 0, errors.New("proxy has no saved request")
	}
	u := &url.URL{
		Scheme:   p.target.Scheme,
		Host:     p.target.Host,
		Path:     saved.Path,
		RawQuery: saved.Query,
	}
	req, err := http.NewRequestWithContext(ctx, saved.Method, u.String(), bytes.NewReader(saved.Body))
	if err != nil {
		return 0, err
	}
	for k, vals := range saved.Header {
		if strings.HasPrefix(k, "X-Lab-") {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

func (p *commitProxy) mainStatuses() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]int, len(p.statuses))
	copy(out, p.statuses)
	return out
}

func (p *commitProxy) mainKeys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.keys))
	copy(out, p.keys)
	return out
}

func (p *commitProxy) allCommits() []recordedCommit {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedCommit, len(p.commits))
	copy(out, p.commits)
	return out
}

func (p *commitProxy) wasPreempted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.preempted
}

func (p *commitProxy) requireMainStatuses(t *testing.T, want ...int) {
	t.Helper()
	got := p.mainStatuses()
	t.Logf("main commit HTTP statuses: %v", got)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("main commit HTTP statuses = %v, want %v", got, want)
	}
}
