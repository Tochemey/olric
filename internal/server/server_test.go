/*
 * Copyright 2018-2024 Burak Sezer
 * Copyright 2025-2026 Arsene Tochemey Gandote
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package server

import (
	"context"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/kapetan-io/tackle/autotls"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"

	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/pkg/flog"
)

func getFreePort() (int, error) {
	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}

	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		return 0, err
	}
	return port, nil
}

// newServerWithPreConditionFunc starts a server on a free port and returns it
// once it is listening.
//
// getFreePort releases the port before the server binds it, so another
// process, or another server started by the same test, can take it in
// between. A server that fails to bind returns from ListenAndServe without
// ever signalling StartedCtx, and a test waiting on that context would block
// forever (observed on CI). The bind outcome is therefore awaited here, with
// a fresh port on failure.
func newServerWithPreConditionFunc(t *testing.T, preCond func(conn redcon.Conn, cmd redcon.Command) bool) *Server {
	l := log.New(os.Stdout, "server-test: ", log.LstdFlags)
	fl := flog.New(l)
	fl.SetLevel(6)
	fl.ShowLineNumber(1)

	const attempts = 3
	for attempt := 1; ; attempt++ {
		bindPort, err := getFreePort()
		if err != nil {
			t.Fatalf("Expected nil. Got: %v", err)
		}
		c := &Config{
			BindAddr:        "127.0.0.1",
			BindPort:        bindPort,
			KeepAlivePeriod: time.Second,
		}
		s := New(c, fl, nil)
		s.SetPreConditionFunc(preCond)

		errCh := make(chan error, 1)
		go func() {
			errCh <- s.ListenAndServe()
		}()

		select {
		case <-s.StartedCtx.Done():
			t.Cleanup(func() {
				if err := s.Shutdown(context.Background()); err != nil {
					t.Fatalf("Expected nil. Got: %v", err)
				}
				// ListenAndServe returns once Shutdown closed the listener;
				// a graceful stop yields nil.
				if err := <-errCh; err != nil {
					t.Errorf("Expected nil. Got: %v", err)
				}
			})
			return s
		case err := <-errCh:
			// Release whatever the failed start allocated before retrying.
			_ = s.Shutdown(context.Background())
			if attempt == attempts {
				t.Fatalf("Expected nil. Got: %v", err)
			}
			t.Logf("server failed to start on port %d, retrying: %v", bindPort, err)
		case <-time.After(10 * time.Second):
			_ = s.Shutdown(context.Background())
			t.Fatalf("server did not start within 10s")
		}
	}
}

func newTLSServerWithPreConditionFunc(t *testing.T, preCond func(conn redcon.Conn, cmd redcon.Command) bool) (*Server, *redis.Client) {
	bindPort, err := getFreePort()
	if err != nil {
		t.Fatalf("Expected nil. Got: %v", err)
	}

	conf := autotls.Config{AutoTLS: true}
	require.NoError(t, autotls.Setup(&conf))

	l := log.New(os.Stdout, "server-test: ", log.LstdFlags)
	fl := flog.New(l)
	fl.SetLevel(6)
	fl.ShowLineNumber(1)
	c := &Config{
		BindAddr:        "127.0.0.1",
		BindPort:        bindPort,
		KeepAlivePeriod: time.Second,
		TLS:             conf.ServerTLS,
	}
	s := New(c, fl, nil)
	s.SetPreConditionFunc(preCond)

	go func() {
		err := s.ListenAndServe()
		if err != nil {
			t.Errorf("Expected nil. Got: %v", err)
		}
	}()

	t.Cleanup(func() {
		err = s.Shutdown(context.Background())
		if err != nil {
			t.Fatalf("Expected nil. Got: %v", err)
		}
	})

	return s, redis.NewClient(&redis.Options{
		Addr:      net.JoinHostPort(c.BindAddr, strconv.Itoa(c.BindPort)),
		TLSConfig: conf.ClientTLS,
	})
}

func newServer(t *testing.T) *Server {
	srv := newServerWithPreConditionFunc(t, nil)
	t.Cleanup(func() {
		require.NoError(t, srv.Shutdown(context.Background()))
	})
	return srv
}

func TestServer_RESP(t *testing.T) {
	s := newServer(t)
	rdb := redis.NewClient(&redis.Options{
		Addr: net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort)),
	})
	respEcho(t, s, rdb)
}

func TestServer_RESP_Stats(t *testing.T) {
	s := newServer(t)
	rdb := redis.NewClient(&redis.Options{
		Addr: net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort)),
	})
	respEcho(t, s, rdb)

	require.NotEqual(t, int64(0), CommandsTotal.Read())
	require.NotEqual(t, int64(0), ConnectionsTotal.Read())
	require.NotEqual(t, int64(0), CurrentConnections.Read())
	require.NotEqual(t, int64(0), WrittenBytesTotal.Read())
	require.NotEqual(t, int64(0), ReadBytesTotal.Read())
}

func TestTSLServer_RESP(t *testing.T) {
	srv, rdb := newTLSServerWithPreConditionFunc(t, nil)
	t.Cleanup(func() {
		require.NoError(t, srv.Shutdown(context.Background()))
	})

	respEcho(t, srv, rdb)
}

func newTestLogger() *flog.Logger {
	l := log.New(os.Stdout, "server-test: ", log.LstdFlags)
	fl := flog.New(l)
	fl.SetLevel(6)
	fl.ShowLineNumber(1)
	return fl
}

func TestServer_HandlerHandleFunc_NilHandler_Panics(t *testing.T) {
	c := &Config{
		BindAddr:        "127.0.0.1",
		BindPort:        0,
		KeepAlivePeriod: time.Second,
	}
	s := New(c, newTestLogger(), nil)

	require.PanicsWithValue(t, "server: nil handler", func() {
		s.ServeMux().HandleFunc("ping", nil)
	})
}

func TestServer_Shutdown_NeverStarted(t *testing.T) {
	c := &Config{
		BindAddr:        "127.0.0.1",
		BindPort:        0,
		KeepAlivePeriod: time.Second,
	}
	s := New(c, newTestLogger(), nil)

	// The server was never started, so server is nil and Shutdown must
	// simply return nil.
	require.NoError(t, s.Shutdown(context.Background()))
}

func TestServer_Shutdown_AlreadyClosed(t *testing.T) {
	bindPort, err := getFreePort()
	require.NoError(t, err)

	c := &Config{
		BindAddr:        "127.0.0.1",
		BindPort:        bindPort,
		KeepAlivePeriod: time.Second,
	}
	s := New(c, newTestLogger(), nil)

	go func() {
		_ = s.ListenAndServe()
	}()

	<-s.StartedCtx.Done()

	require.NoError(t, s.Shutdown(context.Background()))
	// The second call hits the already-closed fast path.
	require.NoError(t, s.Shutdown(context.Background()))
}

func TestServer_SetPreConditionFunc_AfterStart(t *testing.T) {
	s := newServer(t)
	<-s.StartedCtx.Done()

	// After the server has started, SetPreConditionFunc must hit the
	// already-started fast path and return without overwriting the
	// precondition. The server started with a nil precondition, so it must
	// remain nil.
	s.SetPreConditionFunc(func(conn redcon.Conn, cmd redcon.Command) bool {
		return false
	})
	require.Nil(t, s.wmux.precond)
}

func TestServer_ServeMux_ReturnsWrapper(t *testing.T) {
	c := &Config{
		BindAddr:        "127.0.0.1",
		BindPort:        0,
		KeepAlivePeriod: time.Second,
	}
	s := New(c, newTestLogger(), nil)
	require.NotNil(t, s.ServeMux())
	require.Same(t, s.wmux, s.ServeMux())
}

func TestServer_ServeRESP_UnknownCommand(t *testing.T) {
	s := newServer(t)
	<-s.StartedCtx.Done()

	rdb := redis.NewClient(&redis.Options{
		Addr: net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort)),
	})

	ctx := context.Background()
	cmd := redis.NewStringCmd(ctx, "thiscommanddoesnotexist")
	err := rdb.Process(ctx, cmd)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown command")
}

func TestServer_ServeRESP_PubSub_WrongArgs(t *testing.T) {
	s := newServer(t)
	<-s.StartedCtx.Done()

	rdb := redis.NewClient(&redis.Options{
		Addr: net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort)),
	})

	ctx := context.Background()
	// "pubsub" with no subcommand triggers the wrong-number-of-arguments branch.
	cmd := redis.NewStringCmd(ctx, "pubsub")
	err := rdb.Process(ctx, cmd)
	require.Error(t, err)
	require.Contains(t, err.Error(), "wrong number of arguments")
}

func TestServer_ListenAndServe_BadAddr(t *testing.T) {
	c := &Config{
		BindAddr:        "256.256.256.256",
		BindPort:        0,
		KeepAlivePeriod: time.Second,
	}
	s := New(c, newTestLogger(), nil)
	err := s.ListenAndServe()
	require.Error(t, err)
}

// Regression test for the startup/shutdown race that hung CI: a Shutdown
// landing before redcon's Serve stores the listener used to hit redcon's
// "not serving" no-op Close, leaving the serve loop running and Shutdown
// blocked on <-s.stopped forever. Shutdown must terminate the serve loop no
// matter which side of that window it lands on, and ListenAndServe must
// report the resulting accept error as a graceful stop.
func TestServer_ShutdownRightAfterStart(t *testing.T) {
	for range 50 {
		bindPort, err := getFreePort()
		require.NoError(t, err)
		c := &Config{
			BindAddr:        "127.0.0.1",
			BindPort:        bindPort,
			KeepAlivePeriod: time.Second,
		}
		s := New(c, newTestLogger(), nil)

		errCh := make(chan error, 1)
		go func() {
			errCh <- s.ListenAndServe()
		}()
		<-s.StartedCtx.Done()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = s.Shutdown(ctx)
		cancel()
		require.NoError(t, err)
		require.NoError(t, <-errCh)
	}
}

// newRelease returns a channel for a handler to block on and the function that
// closes it. The channel is closed at the end of the test too, so a failed check
// is reported instead of hanging the shutdown of the server.
func newRelease(t *testing.T) (release <-chan struct{}, unblock func()) {
	t.Helper()

	ch := make(chan struct{})
	unblock = sync.OnceFunc(func() { close(ch) })
	t.Cleanup(unblock)
	return ch, unblock
}

// blockingCommand registers a handler for command that replies OK once release
// is closed, sends the command through rdb and returns when the handler runs.
// The outcome of the command is sent to the returned channel.
func blockingCommand(t *testing.T, s *Server, rdb *redis.Client, command string, release <-chan struct{}) <-chan error {
	t.Helper()

	entered := make(chan struct{})
	s.ServeMux().HandleFunc(command, func(conn redcon.Conn, _ redcon.Command) {
		close(entered)
		<-release
		conn.WriteString(protocol.StatusOK)
	})

	result := make(chan error, 1)
	go func() {
		result <- rdb.Do(context.Background(), command).Err()
	}()

	<-entered
	return result
}

// newNoRetryClient returns a client of s that reports the first outcome of a
// command, so a test sees a lost reply instead of a retry hiding it.
func newNoRetryClient(t *testing.T, s *Server) *redis.Client {
	t.Helper()

	rdb := redis.NewClient(&redis.Options{
		Addr:       net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort)),
		MaxRetries: -1,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestServer_Shutdown_WaitsForRunningCommands(t *testing.T) {
	// One command of each kind the gate counts.
	for _, command := range []string{protocol.DMap.Get, protocol.DMap.PutEntry} {
		t.Run(command, func(t *testing.T) {
			s := newServer(t)
			rdb := newNoRetryClient(t, s)
			s.ServeMux().HandleFunc(protocol.DMap.GetEntry, func(conn redcon.Conn, _ redcon.Command) {
				conn.WriteString(protocol.StatusOK)
			})

			release, unblock := newRelease(t)
			running := blockingCommand(t, s, rdb, command, release)

			done := make(chan error, 1)
			go func() {
				done <- s.Shutdown(context.Background())
			}()

			require.Eventually(t, func() bool {
				return s.gate.phase.Load() == phaseClosed
			}, 5*time.Second, time.Millisecond)

			// Served by a draining server, refused by a closing one.
			err := rdb.Do(context.Background(), protocol.DMap.GetEntry).Err()
			require.ErrorIs(t, protocol.ConvertError(err), protocol.ErrServerGone)

			unblock()
			require.NoError(t, <-running, "the reply of a running command was lost")
			require.NoError(t, <-done)
		})
	}
}

func TestServer_Shutdown_RunningCommandsBoundedByContext(t *testing.T) {
	s := newServer(t)
	release := make(chan struct{})
	defer close(release)
	running := blockingCommand(t, s, newNoRetryClient(t, s), protocol.DMap.Get, release)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, s.Shutdown(ctx), context.DeadlineExceeded)
	require.Error(t, <-running)
}

func TestServer_Shutdown_WaitsForRunningCommands_TLS(t *testing.T) {
	s, rdb := newTLSServerWithPreConditionFunc(t, nil)
	<-s.StartedCtx.Done()

	release, unblock := newRelease(t)
	running := blockingCommand(t, s, rdb, protocol.DMap.Get, release)

	done := make(chan error, 1)
	go func() {
		done <- s.Shutdown(context.Background())
	}()

	require.Eventually(t, func() bool {
		return s.gate.phase.Load() == phaseClosed
	}, 5*time.Second, time.Millisecond)

	unblock()
	require.NoError(t, <-running)
	require.NoError(t, <-done)
}
