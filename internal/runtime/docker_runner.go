package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"time"
)

type StartRequest struct {
	SessionID     string
	AgentID       string
	WorkspaceMode WorkspaceMode
	WorkspacePath string
}

type ContainerRef struct {
	ID       string
	Name     string
	BaseURL  string
	ImageRef string
}

type DockerRunner struct {
	imageRef string
	bin      string
}

func NewDockerRunner(imageRef string) *DockerRunner {
	return &DockerRunner{
		imageRef: imageRef,
		bin:      "docker",
	}
}

func (r *DockerRunner) Start(ctx context.Context, req StartRequest) (ContainerRef, error) {
	if err := ctx.Err(); err != nil {
		return ContainerRef{}, err
	}
	if r == nil {
		return ContainerRef{}, errors.New("docker runner is nil")
	}
	if r.imageRef == "" {
		return ContainerRef{}, errors.New("docker image is required")
	}
	if req.SessionID == "" {
		return ContainerRef{}, errors.New("session id is required")
	}
	if req.AgentID == "" {
		return ContainerRef{}, errors.New("agent id is required")
	}
	if !isValidWorkspaceMode(req.WorkspaceMode) {
		return ContainerRef{}, fmt.Errorf("unsupported workspace mode: %s", req.WorkspaceMode)
	}
	if req.WorkspacePath == "" {
		return ContainerRef{}, errors.New("workspace path is required")
	}

	containerName := dockerContainerName(req.SessionID)
	args := []string{
		"run",
		"-d",
		"--rm",
		"--name", containerName,
		"-e", "PORT=8080",
		"-e", "APP_SERVER_SESSION_ID=" + req.SessionID,
		"-e", "APP_SERVER_AGENT_ID=" + req.AgentID,
		"-e", "APP_SERVER_WORKSPACE_MODE=" + string(req.WorkspaceMode),
		"-e", "APP_SERVER_WORKSPACE_PATH=" + req.WorkspacePath,
		"-p", "127.0.0.1::8080",
		r.imageRef,
	}

	containerID, err := r.run(ctx, args...)
	if err != nil {
		return ContainerRef{}, err
	}
	containerID = strings.TrimSpace(containerID)
	if containerID == "" {
		return ContainerRef{}, fmt.Errorf("%w: docker run returned empty container id", ErrUnavailable)
	}

	baseURL, err := r.baseURL(ctx, containerID)
	if err != nil {
		_ = r.Stop(context.Background(), containerID)
		return ContainerRef{}, err
	}

	return ContainerRef{
		ID:       containerID,
		Name:     containerName,
		BaseURL:  baseURL,
		ImageRef: r.imageRef,
	}, nil
}

func (r *DockerRunner) Stop(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return errors.New("docker runner is nil")
	}
	if id == "" {
		return errors.New("container id is required")
	}

	if _, err := r.run(ctx, "rm", "-f", id); err != nil {
		if isDockerMissingContainerError(err) {
			return nil
		}
		return err
	}

	return nil
}

func (r *DockerRunner) baseURL(ctx context.Context, id string) (string, error) {
	output, err := r.run(ctx, "port", id, "8080/tcp")
	if err != nil {
		return "", err
	}

	line := firstNonEmptyLine(output)
	if line == "" {
		return "", fmt.Errorf("%w: docker port returned empty mapping", ErrUnavailable)
	}

	_, port, err := net.SplitHostPort(line)
	if err != nil {
		return "", fmt.Errorf("%w: parse docker port output %q: %v", ErrUnavailable, line, err)
	}

	return "http://127.0.0.1:" + port, nil
}

func (r *DockerRunner) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, r.bin, args...)
	out, err := cmd.CombinedOutput()
	output := string(out)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if isDockerMissingBinaryError(err) || isDockerMissingDaemonOutput(output) || isDockerMissingContainerOutput(output) {
			return "", fmt.Errorf("%w: %s", ErrUnavailable, strings.TrimSpace(output))
		}
		trimmed := strings.TrimSpace(output)
		if trimmed == "" {
			trimmed = err.Error()
		}
		return "", fmt.Errorf("%w: docker %s: %s", ErrUnavailable, strings.Join(args, " "), trimmed)
	}

	return output, nil
}

func dockerContainerName(sessionID string) string {
	replacer := strings.NewReplacer("/", "-", ":", "-", "_", "-", " ", "-")
	return "cli2a2a-runtime-" + replacer.Replace(sessionID) + "-" + fmt.Sprintf("%d", time.Now().UnixNano())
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

func isDockerMissingBinaryError(err error) bool {
	return errors.Is(err, exec.ErrNotFound)
}

func isDockerMissingDaemonOutput(output string) bool {
	msg := strings.ToLower(output)
	return strings.Contains(msg, "cannot connect to the docker daemon") ||
		strings.Contains(msg, "is the docker daemon running") ||
		strings.Contains(msg, "permission denied")
}

func isDockerMissingContainerError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no such container") ||
		strings.Contains(msg, "no such image") ||
		strings.Contains(msg, "container not found")
}

func isDockerMissingContainerOutput(output string) bool {
	msg := strings.ToLower(output)
	return strings.Contains(msg, "no such container") ||
		strings.Contains(msg, "no such image") ||
		strings.Contains(msg, "container not found")
}
