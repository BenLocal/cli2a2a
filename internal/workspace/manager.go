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

func NewManager(root string) *Manager {
	return &Manager{root: root}
}

func (m *Manager) Prepare(ctx context.Context, req Request) (Workspace, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Workspace{}, err
		}
	}

	switch req.Mode {
	case WorkspaceEphemeral:
		if req.SessionID == "" {
			return Workspace{}, errors.New("workspace session id is required")
		}

		hostPath := filepath.Join(m.root, req.SessionID)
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
