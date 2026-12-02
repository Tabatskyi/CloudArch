package analyst

import (
	"encoding/json"
	"net/http"
	"strings"
)

// HTTPHandler returns the HTTP handler exposing GET /health and POST /api/v1/analyst/ask.
func (a *Agent) HTTPHandler() http.Handler {
	mux := http.NewServeMux()

	health := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeAnalystJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"service": "analyst-agent",
			"mode":    a.Mode(),
		})
	}
	mux.HandleFunc("/health", health)
	mux.HandleFunc("/healthz", health)

	mux.HandleFunc("/api/v1/analyst/ask", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Question string `json:"question"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			writeAnalystJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
			return
		}
		if strings.TrimSpace(req.Question) == "" {
			writeAnalystJSON(w, http.StatusBadRequest, map[string]string{"error": "question is required"})
			return
		}

		resp, err := a.Ask(r.Context(), req.Question)
		if err != nil {
			a.logger.Warn("analyst_ask_failed", "error", err.Error())
			writeAnalystJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeAnalystJSON(w, http.StatusOK, resp)
	})

	return mux
}

func writeAnalystJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(payload)
}
