package cmd

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// callLog records the order of shutdown steps across goroutines.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *callLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

// blockingServer starts serveUntilDone with a handler that blocks until release is closed.
func blockingServer(t *testing.T, timeout time.Duration) (addr string, cancel context.CancelFunc, entered, release chan struct{}, done chan error, log *callLog) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	entered = make(chan struct{})
	release = make(chan struct{})
	log = &callLog{}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte("ok"))
		log.add("handler")
	})}

	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() {
		done <- serveUntilDone(ctx, srv, ln, func() { log.add("stop") }, timeout)
	}()
	return ln.Addr().String(), cancel, entered, release, done, log
}

func get(addr string) (string, error) {
	resp, err := http.Get("http://" + addr + "/")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

func TestServeUntilDoneDrainsRequestsBeforeStop(t *testing.T) {
	addr, cancel, entered, release, done, log := blockingServer(t, 5*time.Second)
	defer cancel()

	type result struct {
		body string
		err  error
	}
	inFlight := make(chan result, 1)
	go func() {
		body, err := get(addr)
		inFlight <- result{body, err}
	}()
	<-entered

	cancel()

	// New connections are refused once shutdown has started.
	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
			return false
		}
		return true
	}, 2*time.Second, 10*time.Millisecond)

	// The dispatcher must not stop while a request is still running.
	select {
	case <-done:
		t.Fatal("serveUntilDone returned before the in-flight request finished")
	case <-time.After(100 * time.Millisecond):
	}
	require.Empty(t, log.get())

	close(release)

	res := <-inFlight
	require.NoError(t, res.err)
	require.Equal(t, "ok", res.body)
	require.NoError(t, <-done)
	require.Equal(t, []string{"handler", "stop"}, log.get())
}

func TestServeUntilDoneStopsAfterTimeout(t *testing.T) {
	addr, cancel, entered, release, done, log := blockingServer(t, 100*time.Millisecond)
	defer cancel()
	defer close(release)

	go func() {
		_, _ = get(addr)
	}()
	<-entered

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("serveUntilDone did not return after the shutdown timeout")
	}
	require.Equal(t, []string{"stop"}, log.get())
}

func TestServeUntilDoneReturnsServeError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, ln.Close())

	stopped := false
	err = serveUntilDone(context.Background(), &http.Server{}, ln, func() { stopped = true }, time.Second)
	require.Error(t, err)
	require.False(t, stopped)
}
