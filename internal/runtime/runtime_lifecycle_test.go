package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestManagerStopRetriesAfterCleanupFailure(t *testing.T) {
	t.Parallel()

	rt := &retryableStopRoundTripper{}
	adapter := &ContainerAdapter{
		baseURL: "http://runtime.local",
		client: &http.Client{
			Transport: rt,
		},
	}
	runner := &retryableStopRunner{}
	manager := &Manager{
		runner: runner,
		sessions: map[string]*managedSession{
			"session-1": {
				session: Session{
					ID:            "session-1",
					AgentID:       "agent-1",
					WorkspaceMode: WorkspaceModeEphemeral,
					WorkspacePath: "/tmp/workspace",
				},
				container: ContainerRef{ID: "container-1"},
				adapter:   adapter,
			},
		},
	}

	ctx := context.Background()
	if err := manager.Stop(ctx, "session-1"); err == nil {
		t.Fatal("expected first stop to fail")
	}

	rt.mu.Lock()
	firstShutdownCalls := rt.shutdownCalls
	rt.mu.Unlock()
	if firstShutdownCalls != 1 {
		t.Fatalf("expected 1 shutdown call after first failure, got %d", firstShutdownCalls)
	}

	runner.mu.Lock()
	firstStopCalls := runner.stopCalls
	runner.mu.Unlock()
	if firstStopCalls != 1 {
		t.Fatalf("expected 1 runner stop call after first failure, got %d", firstStopCalls)
	}

	if err := manager.Stop(ctx, "session-1"); err != nil {
		t.Fatalf("expected second stop to succeed, got %v", err)
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.shutdownCalls != 2 {
		t.Fatalf("expected 2 shutdown calls after retry, got %d", rt.shutdownCalls)
	}

	runner.mu.Lock()
	defer runner.mu.Unlock()
	if runner.stopCalls != 2 {
		t.Fatalf("expected 2 runner stop calls after retry, got %d", runner.stopCalls)
	}
}

func TestHTTPEventStreamRecvHonorsPerCallContext(t *testing.T) {
	t.Parallel()

	pr, pw := io.Pipe()
	t.Cleanup(func() {
		_ = pw.Close()
	})

	stream := &httpEventStream{
		body:    pr,
		decoder: json.NewDecoder(pr),
	}
	go func() {
		_, _ = pw.Write([]byte(`{"id":"event-1","session_id":"session-1","sequence_no":1,"type":"task.started","created_at":"2024-01-01T00:00:00Z"`))
	}()

	recvCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := stream.Recv(recvCtx)
		done <- err
	}()

	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation error, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("recv did not return after context cancellation")
	}
}

type retryableStopRoundTripper struct {
	mu            sync.Mutex
	shutdownCalls int
}

func (rt *retryableStopRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	switch req.URL.Path {
	case "/v1/sessions/session-1/shutdown":
		rt.shutdownCalls++
		if rt.shutdownCalls == 1 {
			return newRoundTripResponse(http.StatusInternalServerError, "transient shutdown failure"), nil
		}
		return newRoundTripResponse(http.StatusNoContent, ""), nil
	default:
		return newRoundTripResponse(http.StatusNotFound, "not found"), nil
	}
}

type retryableStopRunner struct {
	mu        sync.Mutex
	stopCalls int
}

func (r *retryableStopRunner) Start(context.Context, StartRequest) (ContainerRef, error) {
	return ContainerRef{}, nil
}

func (r *retryableStopRunner) Stop(context.Context, string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.stopCalls++
	if r.stopCalls == 1 {
		return errors.New("transient stop failure")
	}
	return nil
}

func newRoundTripResponse(statusCode int, body string) *http.Response {
	return &http.Response{
		StatusCode: statusCode,
		Status:     http.StatusText(statusCode),
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}
