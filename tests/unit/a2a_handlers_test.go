package unit_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"cli2a2a/internal/a2a"
)

func TestHealthEndpointPlaceholder(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rr := httptest.NewRecorder()

	handler := a2a.NewServer(nil)
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
}
