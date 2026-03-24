package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type WorkspaceMode string

const (
	WorkspaceEphemeral WorkspaceMode = "ephemeral"
	WorkspaceBind      WorkspaceMode = "bind"
)

type Request struct {
	Mode      WorkspaceMode
	SessionID string
	HostPath  string
}

type Workspace struct {
	Mode     WorkspaceMode
	HostPath string
}

type Manager struct {
	root string
}

func NewManager(root string) (*Manager, error) {
	if root == "" {
		return nil, errors.New("workspace root is required")
	}
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("workspace root must be absolute: %q", root)
	}

	cleanRoot := filepath.Clean(root)
	info, err := os.Stat(cleanRoot)
	if err != nil {
		return nil, fmt.Errorf("stat workspace root: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace root is not a directory: %q", cleanRoot)
	}

	resolvedRoot, err := filepath.EvalSymlinks(cleanRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace root: %w", err)
	}

	return &Manager{root: resolvedRoot}, nil
}

func (m *Manager) Prepare(ctx context.Context, req Request) (Workspace, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Workspace{}, err
		}
	}

	switch req.Mode {
	case WorkspaceEphemeral:
		name, err := safeSessionDirName(req.SessionID)
		if err != nil {
			return Workspace{}, err
		}

		hostPath := filepath.Join(m.root, name)
		if info, err := os.Lstat(hostPath); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return Workspace{}, fmt.Errorf("workspace path is a symlink: %s", hostPath)
		}
		if err := os.MkdirAll(hostPath, 0o755); err != nil {
			return Workspace{}, fmt.Errorf("create ephemeral workspace: %w", err)
		}

		return Workspace{
			Mode:     WorkspaceEphemeral,
			HostPath: hostPath,
		}, nil
	case WorkspaceBind:
		if req.HostPath == "" {
			return Workspace{}, errors.New("workspace host path is required")
		}

		info, err := os.Stat(req.HostPath)
		if err != nil {
			return Workspace{}, fmt.Errorf("stat bind workspace: %w", err)
		}
		if !info.IsDir() {
			return Workspace{}, fmt.Errorf("workspace host path is not a directory: %s", req.HostPath)
		}

		return Workspace{
			Mode:     WorkspaceBind,
			HostPath: req.HostPath,
		}, nil
	default:
		return Workspace{}, fmt.Errorf("unsupported workspace mode: %s", req.Mode)
	}
}

func safeSessionDirName(sessionID string) (string, error) {
	if sessionID == "" {
		return "", errors.New("workspace session id is required")
	}
	if sessionID == "." || sessionID == ".." {
		return "", fmt.Errorf("invalid workspace session id: %q", sessionID)
	}
	if sessionID != filepath.Base(sessionID) {
		return "", fmt.Errorf("invalid workspace session id: %q", sessionID)
	}

	return sessionID, nil
}
