package a2a

import (
	"encoding/json"
	"net/http"
)

type agentInfo struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	Description    string   `json:"description,omitempty"`
	WorkspaceModes []string `json:"workspace_modes,omitempty"`
	Status         string   `json:"status,omitempty"`
}

type agentsResponse struct {
	Agents []agentInfo `json:"agents"`
}

func (s *server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

func (s *server) handleAgents(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, agentsResponse{
		Agents: []agentInfo{
			{
				ID:             "codex-agent",
				Name:           "Codex Agent",
				Description:    "Minimal A2A gateway agent",
				WorkspaceModes: []string{"ephemeral", "bind"},
				Status:         "available",
			},
		},
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
