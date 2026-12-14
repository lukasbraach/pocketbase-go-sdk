package pocketbase

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// PocketBase may reject a token long before the hour the client gives it is
// over. The client must then log in again and repeat the request, not fail
// every call until the hour has passed.
func TestClient_LogsInAgainWhenTheTokenIsRejected(t *testing.T) {
	var (
		mu     sync.Mutex
		logins int
		valid  string
	)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/collections/_superusers/auth-with-password", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		logins++
		valid = fmt.Sprintf("token-%d", logins)
		token := valid
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"token":%q}`, token)
	})
	mux.HandleFunc("PATCH /api/collections/posts/records/p1", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ok := r.Header.Get("Authorization") == valid
		mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := NewClient(srv.URL,
		WithAdminEmailPassword("a@example.com", "secret"),
		WithRetry(1, time.Millisecond, time.Millisecond))
	if err := client.Update("posts", "p1", map[string]any{"a": 1}); err != nil {
		t.Fatalf("first update: %v", err)
	}

	mu.Lock()
	valid = "revoked-on-the-server"
	mu.Unlock()

	if err := client.Update("posts", "p1", map[string]any{"a": 2}); err != nil {
		t.Fatalf("update after the token was rejected: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if logins != 2 {
		t.Errorf("%d logins, want 2: one at the start and one after the 401", logins)
	}
}

// A PocketBase that accepts the connection and never answers must not hold a
// caller forever.
func TestClient_ResponseHeaderTimeoutEndsAStalledRequest(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)

	client := NewClient(srv.URL,
		WithResponseHeaderTimeout(100*time.Millisecond),
		WithRetry(0, time.Millisecond, time.Millisecond))
	done := make(chan error, 1)
	go func() { done <- client.Update("posts", "p1", map[string]any{"a": 1}) }()
	select {
	case err := <-done:
		if err == nil {
			t.Error("the stalled request succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the request is still waiting for a server that never answers")
	}
}
