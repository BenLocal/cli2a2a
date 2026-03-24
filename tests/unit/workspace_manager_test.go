package unit_test

import (
	"context"
	"path/filepath"
	"testing"

	"cli2a2a/internal/workspace"
)

func TestPrepareEphemeralWorkspace(t *testing.T) {
	root := t.TempDir()
	mgr := workspace.NewManager(root)

	ws, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:      workspace.WorkspaceEphemeral,
		SessionID: "session-1",
	})
	if err != nil {
		t.Fatalf("prepare ephemeral workspace: %v", err)
	}

	wantPath := filepath.Join(root, "session-1")
	if ws.HostPath != wantPath {
		t.Fatalf("expected host path %q, got %q", wantPath, ws.HostPath)
	}
}

func TestPrepareEphemeralWorkspaceRejectsTraversalSessionID(t *testing.T) {
	root := t.TempDir()
	mgr := workspace.NewManager(root)

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:      workspace.WorkspaceEphemeral,
		SessionID: "../outside",
	})
	if err == nil {
		t.Fatal("expected traversal session id to be rejected")
	}
}

func TestPrepareBindWorkspaceRejectsMissingPath(t *testing.T) {
	root := t.TempDir()
	mgr := workspace.NewManager(root)

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:     workspace.WorkspaceBind,
		HostPath: filepath.Join(root, "missing"),
	})
	if err == nil {
		t.Fatal("expected validation error")
	}
}
