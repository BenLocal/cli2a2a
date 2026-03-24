package unit_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"cli2a2a/internal/workspace"
)

func TestPrepareEphemeralWorkspace(t *testing.T) {
	root := t.TempDir()
	mgr := mustNewManager(t, root)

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
	mgr := mustNewManager(t, root)

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:      workspace.WorkspaceEphemeral,
		SessionID: "../outside",
	})
	if err == nil {
		t.Fatal("expected traversal session id to be rejected")
	}
}

func TestPrepareEphemeralWorkspaceRejectsSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	mgr := mustNewManager(t, root)

	outside := t.TempDir()
	linkPath := filepath.Join(root, "linked")
	if err := os.Symlink(outside, linkPath); err != nil {
		t.Skipf("symlink setup failed: %v", err)
	}

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:      workspace.WorkspaceEphemeral,
		SessionID: "linked",
	})
	if err == nil {
		t.Fatal("expected symlink session id to be rejected")
	}
}

func TestPrepareBindWorkspaceRejectsMissingPath(t *testing.T) {
	root := t.TempDir()
	mgr := mustNewManager(t, root)

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:     workspace.WorkspaceBind,
		HostPath: filepath.Join(root, "missing"),
	})
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestPrepareBindWorkspaceAcceptsDirectory(t *testing.T) {
	root := t.TempDir()
	mgr := mustNewManager(t, root)

	ws, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:     workspace.WorkspaceBind,
		HostPath: root,
	})
	if err != nil {
		t.Fatalf("prepare bind workspace: %v", err)
	}
	if ws.HostPath != root {
		t.Fatalf("expected host path %q, got %q", root, ws.HostPath)
	}
}

func TestPrepareBindWorkspaceRejectsFilePath(t *testing.T) {
	root := t.TempDir()
	mgr := mustNewManager(t, root)

	filePath := filepath.Join(root, "workspace.txt")
	if err := os.WriteFile(filePath, []byte("data"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	_, err := mgr.Prepare(context.Background(), workspace.Request{
		Mode:     workspace.WorkspaceBind,
		HostPath: filePath,
	})
	if err == nil {
		t.Fatal("expected file path to be rejected")
	}
}

func TestNewManagerRejectsInvalidRoot(t *testing.T) {
	for _, root := range []string{"", "relative/workspace"} {
		if _, err := workspace.NewManager(root); err == nil {
			t.Fatalf("expected root %q to be rejected", root)
		}
	}
}

func mustNewManager(t *testing.T, root string) *workspace.Manager {
	t.Helper()

	mgr, err := workspace.NewManager(root)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	return mgr
}
