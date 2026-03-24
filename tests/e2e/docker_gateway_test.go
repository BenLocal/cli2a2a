package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	runtimeapi "cli2a2a/internal/runtime"
)

func TestDockerGateway_StreamsTaskThroughDockerRuntime(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping docker e2e in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	imageRef, cleanup := buildRuntimeImage(t, ctx)
	defer cleanup()

	runner := runtimeapi.NewDockerRunner(imageRef)
	manager := runtimeapi.NewManager(runner)

	workspaceDir := t.TempDir()
	session, err := manager.CreateOrResumeSession(ctx, runtimeapi.CreateOrResumeSessionRequest{
		SessionID:     "session-e2e",
		AgentID:       "agent-e2e",
		WorkspaceMode: runtimeapi.WorkspaceModeEphemeral,
		WorkspacePath: workspaceDir,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	stream, err := manager.SendUserMessage(ctx, runtimeapi.SendUserMessageRequest{
		SessionID: session.ID,
		TaskID:    "task-e2e",
		Message:   "hello docker runtime",
	})
	if err != nil {
		t.Fatalf("send user message: %v", err)
	}

	events := collectEvents(t, ctx, stream)
	if got, want := len(events), 3; got != want {
		t.Fatalf("expected %d events, got %d", want, got)
	}
	if events[0].Type != runtimeapi.EventTypeTaskStarted {
		t.Fatalf("expected first event type %q, got %q", runtimeapi.EventTypeTaskStarted, events[0].Type)
	}
	if events[1].Type != runtimeapi.EventTypeTaskOutput {
		t.Fatalf("expected second event type %q, got %q", runtimeapi.EventTypeTaskOutput, events[1].Type)
	}
	if events[2].Type != runtimeapi.EventTypeTaskCompleted {
		t.Fatalf("expected third event type %q, got %q", runtimeapi.EventTypeTaskCompleted, events[2].Type)
	}
	if events[0].SessionID != session.ID || events[1].SessionID != session.ID || events[2].SessionID != session.ID {
		t.Fatalf("expected all events to belong to session %q", session.ID)
	}
	if events[0].TaskID == nil || *events[0].TaskID != "task-e2e" {
		t.Fatalf("expected task id on started event, got %#v", events[0].TaskID)
	}
	startedPayload := mustEventPayload(t, events[0])
	if startedPayload["message"] != "hello docker runtime" {
		t.Fatalf("expected started payload message, got %#v", startedPayload["message"])
	}
	outputPayload := mustEventPayload(t, events[1])
	if outputPayload["content"] != "ack: hello docker runtime" {
		t.Fatalf("expected output payload content, got %#v", outputPayload["content"])
	}
	completedPayload := mustEventPayload(t, events[2])
	if completedPayload["result"] != "completed" {
		t.Fatalf("expected completed payload result, got %#v", completedPayload["result"])
	}

	if err := manager.ShutdownSession(ctx, runtimeapi.ShutdownSessionRequest{SessionID: session.ID}); err != nil {
		t.Fatalf("shutdown session: %v", err)
	}
}

func TestDockerGateway_RejectsInvalidWorkspaceMode(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping docker e2e in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	imageRef, cleanupImage := buildRuntimeImage(t, ctx)
	defer cleanupImage()

	baseURL, cleanupContainer := startRuntimeContainer(t, ctx, imageRef)
	defer cleanupContainer()

	body, err := json.Marshal(map[string]string{
		"session_id":     "session-invalid-mode",
		"agent_id":       "agent-e2e",
		"workspace_mode": "unsupported",
		"workspace_path": t.TempDir(),
	})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/sessions", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("send request: %v", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid workspace mode, got %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if !strings.Contains(strings.ToLower(string(respBody)), "invalid workspace mode") {
		t.Fatalf("expected invalid workspace mode response, got %s", strings.TrimSpace(string(respBody)))
	}
}

func collectEvents(t *testing.T, ctx context.Context, stream runtimeapi.EventStream) []runtimeapi.Event {
	t.Helper()

	var events []runtimeapi.Event
	for {
		event, err := stream.Recv(ctx)
		if errors.Is(err, io.EOF) {
			return events
		}
		if err != nil {
			t.Fatalf("recv event: %v", err)
		}
		events = append(events, event)
	}
}

func buildRuntimeImage(t *testing.T, ctx context.Context) (string, func()) {
	t.Helper()

	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not available")
	}
	infoOutput, err := runDockerCommand(ctx, "info")
	if err != nil {
		if isDockerUnavailableOutput(err, infoOutput) {
			t.Skipf("docker daemon is not available: %v\n%s", err, infoOutput)
		}
		t.Fatalf("docker info: %v\n%s", err, infoOutput)
	}

	tag := fmt.Sprintf("cli2a2a-gateway-e2e:%d", time.Now().UnixNano())
	output, err := runDockerCommand(ctx, "build", "-f", "Dockerfile.gateway", "-t", tag, ".")
	if err != nil {
		if isDockerUnavailableOutput(err, output) {
			t.Skipf("docker image build unavailable: %v\n%s", err, output)
		}
		t.Fatalf("docker build failed: %v\n%s", err, output)
	}

	return tag, func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, _ = runDockerCommand(cleanupCtx, "rmi", "-f", tag)
	}
}

func startRuntimeContainer(t *testing.T, ctx context.Context, imageRef string) (string, func()) {
	t.Helper()

	containerName := fmt.Sprintf("cli2a2a-gateway-e2e-%d", time.Now().UnixNano())
	containerID, err := runDockerCommand(ctx, "run", "-d", "--rm", "--name", containerName, "-p", "127.0.0.1::8080", imageRef)
	if err != nil {
		t.Fatalf("docker run failed: %v", err)
	}

	id := strings.TrimSpace(containerID)
	if id == "" {
		t.Fatal("docker run returned empty container id")
	}

	portOutput, err := runDockerCommand(ctx, "port", id, "8080/tcp")
	if err != nil {
		t.Fatalf("docker port failed: %v\n%s", err, portOutput)
	}
	line := firstNonEmptyLine(portOutput)
	if line == "" {
		t.Fatalf("docker port returned empty mapping for container %s", id)
	}
	_, port, err := net.SplitHostPort(line)
	if err != nil {
		t.Fatalf("parse docker port mapping %q: %v", line, err)
	}
	baseURL := "http://127.0.0.1:" + port
	waitForRuntimeHealth(t, ctx, baseURL)

	return baseURL, func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, _ = runDockerCommand(cleanupCtx, "rm", "-f", id)
	}
}

func waitForRuntimeHealth(t *testing.T, ctx context.Context, baseURL string) {
	t.Helper()

	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz", nil)
		if err == nil {
			resp, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return
				}
			}
		}

		select {
		case <-ctx.Done():
			t.Fatalf("runtime health check timed out: %v", ctx.Err())
		case <-deadline.C:
			t.Fatal("runtime health check timed out")
		case <-ticker.C:
		}
	}
}

func runDockerCommand(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func isDockerUnavailableOutput(err error, output string) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error() + "\n" + output)
	switch {
	case strings.Contains(msg, "cannot connect to the docker daemon"):
		return true
	case strings.Contains(msg, "permission denied"):
		return true
	case strings.Contains(msg, "no such file or directory"):
		return true
	case strings.Contains(msg, "not found"):
		return true
	}
	return false
}

func firstNonEmptyLine(v string) string {
	for _, line := range strings.Split(v, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			return line
		}
	}
	return ""
}

func mustEventPayload(t *testing.T, event runtimeapi.Event) map[string]any {
	t.Helper()

	if len(event.Payload) == 0 {
		t.Fatal("expected event payload")
	}
	var decoded map[string]any
	if err := json.Unmarshal(event.Payload, &decoded); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	return decoded
}
