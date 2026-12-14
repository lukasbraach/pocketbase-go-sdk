package pocketbase

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
)

// realtimeServer is a minimal PocketBase realtime endpoint: it accepts the
// connection, sends PB_CONNECT and holds the stream open.
func realtimeServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/realtime", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "id: c1\nevent: PB_CONNECT\ndata: {\"clientId\":\"c1\"}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	mux.HandleFunc("POST /api/realtime", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	return httptest.NewServer(mux)
}

// A stream that breaks while PocketBase restarts must end the subscription
// when the caller turned reconnects off: the closed channel is how the caller
// learns that it has to subscribe again and re-read what it missed. A refused
// connection must not crash the process either.
func TestSubscribe_BrokenStreamClosesTheChannel(t *testing.T) {
	srv := realtimeServer(t)
	client := NewClient(srv.URL, WithRetry(0, time.Millisecond, time.Millisecond))

	stream, err := CollectionSet[map[string]any](client, "posts").
		SubscribeWith(SubscribeOptions{ReconnectStrategy: &backoff.StopBackOff{}}, "posts")
	if err != nil {
		srv.Close()
		t.Fatalf("subscribe: %v", err)
	}
	events := stream.Events()
	<-stream.Ready()

	srv.CloseClientConnections()
	srv.Close()

	select {
	case _, ok := <-events:
		if ok {
			t.Fatal("got an event from a server that is gone")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the channel stayed open after the stream broke")
	}
	stream.Unsubscribe() // a second end must be harmless
}

// With reconnects on, a refused connection is retried, not a nil dereference.
func TestSubscribe_RefusedReconnectDoesNotPanic(t *testing.T) {
	srv := realtimeServer(t)
	client := NewClient(srv.URL, WithRetry(0, time.Millisecond, time.Millisecond))

	stream, err := CollectionSet[map[string]any](client, "posts").
		SubscribeWith(SubscribeOptions{ReconnectStrategy: backoff.NewConstantBackOff(20 * time.Millisecond)}, "posts")
	if err != nil {
		srv.Close()
		t.Fatalf("subscribe: %v", err)
	}
	<-stream.Ready()

	srv.CloseClientConnections()
	srv.Close()

	time.Sleep(300 * time.Millisecond) // several refused attempts
	stream.Unsubscribe()
}

// PocketBase can end a stream and accept the next one at once. A caller that
// turned reconnects off must still see the channel close: a silent reconnect
// would hide that events were missed.
func TestSubscribe_DroppedStreamIsNotReopenedBehindTheCaller(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/realtime", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "id: c1\nevent: PB_CONNECT\ndata: {\"clientId\":\"c1\"}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(100 * time.Millisecond) // then the server ends the stream
	})
	mux.HandleFunc("POST /api/realtime", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := NewClient(srv.URL, WithRetry(0, time.Millisecond, time.Millisecond))

	stream, err := CollectionSet[map[string]any](client, "posts").
		SubscribeWith(SubscribeOptions{ReconnectStrategy: &backoff.StopBackOff{}}, "posts")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	select {
	case _, ok := <-stream.Events():
		if ok {
			t.Fatal("got an event nobody sent")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the channel stayed open after the server ended the stream")
	}
}
