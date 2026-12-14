package pocketbase

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/SierraSoftworks/multicast/v2"
	"github.com/cenkalti/backoff/v4"
	"github.com/donovanhide/eventsource"
)

type Event[T any] struct {
	Action string `json:"action"`
	Record T      `json:"record"`
	Error  error  `json:"-"`
}

func (c *Collection[T]) Subscribe(targets ...string) (*Stream[T], error) {
	opts := SubscribeOptions{
		ReconnectStrategy: &backoff.ZeroBackOff{},
	}
	return c.SubscribeWith(opts, targets...)
}

type SubscribeOptions struct {
	ReconnectStrategy backoff.BackOff
}

// SubscribeWith opens the realtime stream and returns once PocketBase has
// accepted the subscription. Events are delivered in the order they arrive.
//
// When the stream breaks, opts.ReconnectStrategy decides whether it is opened
// again. Events sent while there was no stream are lost, and the caller is
// not told about a reconnect: one that has to re-read what it missed passes
// backoff.StopBackOff and subscribes again itself. Once the strategy gives up,
// or after Unsubscribe, the channel of Events is closed.
func (c *Collection[T]) SubscribeWith(opts SubscribeOptions, targets ...string) (*Stream[T], error) {
	if err := c.Authorize(); err != nil {
		return nil, err
	}

	if len(targets) == 0 {
		targets = []string{c.Name}
	}

	stream := newStream[T]()
	ctx, cancel := context.WithCancel(context.Background())
	stream.unsubscribe = cancel
	stream.ready.Lock()

	// connect opens one stream and subscribes it. The caller closes the body.
	connect := func() (*eventsource.Decoder, io.Closer, error) {
		req := c.client.R().SetContext(ctx).SetDoNotParseResponse(true)
		resp, err := req.Get(c.url + "/api/realtime")
		if err != nil {
			// A failed request may still carry a response to release.
			if resp != nil && resp.RawResponse != nil {
				_ = resp.RawBody().Close()
			}
			return nil, nil, err
		}
		body := resp.RawBody()
		if code := resp.StatusCode(); code != http.StatusOK {
			_ = body.Close()
			return nil, nil, fmt.Errorf("realtime stream failed. resp status code is %v", code)
		}

		d := eventsource.NewDecoder(body)
		ev, err := d.Decode()
		if err == nil {
			if event := ev.Event(); event != "PB_CONNECT" {
				err = fmt.Errorf("first event must be PB_CONNECT, but got %s", event)
			}
		}
		if err == nil {
			err = c.authSubscribeStream([]byte(ev.Data()), targets)
		}
		if err != nil {
			_ = body.Close()
			return nil, nil, err
		}
		return d, body, nil
	}

	// read delivers the stream's events, one at a time, until it breaks.
	read := func(d *eventsource.Decoder, body io.Closer) error {
		defer body.Close()
		for {
			ev, err := d.Decode()
			if err != nil {
				return err
			}
			var e Event[T]
			if c.sseDebug {
				log.Printf("SSE event: %+v", ev)
			}
			e.Error = json.Unmarshal([]byte(ev.Data()), &e)
			select {
			case stream.channel.C <- e:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	d, body, err := connect()
	if err != nil {
		cancel()
		return nil, err
	}
	stream.ready.Unlock()

	go func() {
		// Only this goroutine sends, so only it may close the channel.
		defer stream.channel.Close()
		defer cancel()
		if err := read(d, body); err != nil && ctx.Err() == nil && c.sseDebug {
			log.Printf("SSE stream broke: %v", err)
		}
		// The strategy is asked before every reconnect, the first one
		// included, so StopBackOff means the stream is never opened again.
		pause := backoff.WithContext(opts.ReconnectStrategy, ctx)
		pause.Reset()
		for {
			wait := pause.NextBackOff()
			if wait == backoff.Stop {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			d, body, err := connect()
			if err != nil {
				continue
			}
			pause.Reset()
			_ = read(d, body)
		}
	}()

	return stream, nil
}

type SubscriptionsSet struct {
	ClientID      string   `json:"clientId"`
	Subscriptions []string `json:"subscriptions"`
}

func (c *Collection[T]) authSubscribeStream(data []byte, targets []string) (err error) {
	var s SubscriptionsSet
	if err = json.Unmarshal(data, &s); err != nil {
		return
	}
	s.Subscriptions = targets
	resp, err := c.client.R().SetBody(s).Post(c.url + "/api/realtime")
	if err != nil {
		return
	}
	if code := resp.StatusCode(); code != http.StatusNoContent {
		return fmt.Errorf("auth subscribe stream failed. resp status code is %v", code)
	}
	return
}

type Stream[T any] struct {
	channel     *multicast.Channel[Event[T]]
	unsubscribe func()

	ready *sync.RWMutex
}

func newStream[T any]() *Stream[T] {
	return &Stream[T]{
		channel: multicast.New[Event[T]](),
		ready:   &sync.RWMutex{},
	}
}

func (s *Stream[T]) Events() <-chan Event[T] {
	return s.channel.Listen().C
}

// Unsubscribe ends the stream. The channel of Events is closed once the
// event in flight, if any, has been delivered or dropped.
func (s *Stream[T]) Unsubscribe() {
	s.unsubscribe()
}

// Deprecated: use <-stream.Ready() instead of
func (s *Stream[T]) WaitAuthReady() error {
	s.ready.RLock()
	defer s.ready.RUnlock()
	return nil
}

func (s *Stream[T]) Ready() <-chan struct{} {
	readyCh := make(chan struct{})
	go func() {
		s.ready.RLock()
		defer s.ready.RUnlock()
		close(readyCh)
	}()
	return readyCh
}
