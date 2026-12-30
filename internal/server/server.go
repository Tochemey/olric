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
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/tidwall/redcon"

	"github.com/tochemey/olric/internal/checkpoint"
	"github.com/tochemey/olric/internal/stats"
	"github.com/tochemey/olric/pkg/flog"
)

var (
	// CommandsTotal is total number of all requests broken down by command (get, put, etc.) and status.
	CommandsTotal = stats.NewInt64Counter()

	// ConnectionsTotal is total number of connections opened since the server started running.
	ConnectionsTotal = stats.NewInt64Counter()

	// CurrentConnections is current number of open connections.
	CurrentConnections = stats.NewInt64Gauge()

	// WrittenBytesTotal is total number of bytes sent by this server to network.
	WrittenBytesTotal = stats.NewInt64Counter()

	// ReadBytesTotal is total number of bytes read by this server from network.
	ReadBytesTotal = stats.NewInt64Counter()
)

type ConServer interface {
	Serve(listener net.Listener) error
	SetIdleClose(duration time.Duration)
	Close() error
}

// Config is a composite type to bundle configuration parameters.
type Config struct {
	BindAddr        string
	BindPort        int
	KeepAlivePeriod time.Duration
	IdleClose       time.Duration
	TLS             *tls.Config
}

type ConnWrapper struct {
	net.Conn
	gate *commandGate

	// drainableBusy and exemptBusy are set while a command of that kind is in
	// flight on this connection, see commandGate.
	drainableBusy atomic.Bool
	exemptBusy    atomic.Bool
}

// settle ends the commands in flight on the connection: their replies have
// been written, or never will be.
func (x *ConnWrapper) settle() {
	if x.drainableBusy.CompareAndSwap(true, false) {
		x.gate.drainable.Add(-1)
	}

	if x.exemptBusy.CompareAndSwap(true, false) {
		x.gate.exempt.Add(-1)
	}
}

// Close closes the connection and ends the commands in flight on it.
func (x *ConnWrapper) Close() error {
	x.settle()
	return x.Conn.Close()
}

func (cw *ConnWrapper) Write(b []byte) (n int, err error) {
	nr, err := cw.Conn.Write(b)
	if err != nil {
		return 0, err
	}

	WrittenBytesTotal.Increase(int64(nr))
	return nr, nil
}

func (cw *ConnWrapper) Read(b []byte) (n int, err error) {
	// redcon flushes the replies of the commands it has read before it reads
	// the next ones.
	cw.settle()

	nr, err := cw.Conn.Read(b)
	if err != nil {
		return 0, err
	}

	ReadBytesTotal.Increase(int64(nr))
	return nr, nil
}

type ListenerWrapper struct {
	net.Listener
	keepAlivePeriod time.Duration
	gate            *commandGate
}

func (lw *ListenerWrapper) Accept() (net.Conn, error) {
	conn, err := lw.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		if lw.keepAlivePeriod != 0 {
			if keepAliveErr := tcpConn.SetKeepAlive(true); keepAliveErr != nil {
				return nil, keepAliveErr
			}
			if keepAliveErr := tcpConn.SetKeepAlivePeriod(lw.keepAlivePeriod); keepAliveErr != nil {
				return nil, keepAliveErr
			}
		}
	}
	return &ConnWrapper{Conn: conn, gate: lw.gate}, nil
}

type Server struct {
	config     *Config
	mux        *ServeMux
	wmux       *ServeMuxWrapper
	server     ConServer
	log        *flog.Logger
	listener   *ListenerWrapper
	checkpoint *checkpoint.Checkpoint
	StartedCtx context.Context
	started    context.CancelFunc
	ctx        context.Context
	cancel     context.CancelFunc
	gate       *commandGate
	// some components of the TCP server should be closed after the listener
	stopped chan struct{}
}

// New creates and returns a new Server.
func New(config *Config, logger *flog.Logger, cp *checkpoint.Checkpoint) *Server {
	if cp == nil {
		cp = checkpoint.New()
	}
	// The server has to be started properly before accepting connections.
	cp.Add()

	ctx, cancel := context.WithCancel(context.Background())
	startedCtx, started := context.WithCancel(context.Background())
	s := &Server{
		config:     config,
		mux:        NewServeMux(),
		log:        logger,
		checkpoint: cp,
		started:    started,
		StartedCtx: startedCtx,
		stopped:    make(chan struct{}),
		ctx:        ctx,
		cancel:     cancel,
		gate:       &commandGate{},
	}
	s.wmux = &ServeMuxWrapper{mux: s.mux, gate: s.gate}
	return s
}

func (s *Server) SetPreConditionFunc(f func(conn redcon.Conn, cmd redcon.Command) bool) {
	select {
	case <-s.StartedCtx.Done():
		// It's already started.
		return
	default:
	}
	s.wmux.precond = f
}

func (s *Server) ServeMux() *ServeMuxWrapper {
	return s.wmux
}

// ListenAndServe listens on the TCP network address addr.
func (s *Server) ListenAndServe() error {
	addr := net.JoinHostPort(s.config.BindAddr, strconv.Itoa(s.config.BindPort))
	lw, err := s.listenerWrapper(addr)
	if err != nil {
		return err
	}

	defer close(s.stopped)
	s.listener = lw

	server := s.getServer(addr)
	if s.config.IdleClose != 0 {
		server.SetIdleClose(s.config.IdleClose)
	}

	s.server = server

	// The TCP server has been started
	s.started()
	s.checkpoint.Pass()
	err = s.server.Serve(lw)
	if err != nil {
		select {
		case <-s.ctx.Done():
			// Shutdown closed the raw listener while the serve loop was still
			// starting up; the resulting accept error is a graceful stop, not
			// a failure.
			err = nil
		default:
		}
	}
	return err
}

// Drain makes the server refuse new commands with ErrServerGone, except the ones
// the rest of the cluster needs until this member has left, and waits until the
// refused kind of commands already running have replied. It returns the error of
// ctx when ctx is done first. The server keeps its connections until Shutdown.
func (x *Server) Drain(ctx context.Context) error {
	return x.gate.drain(ctx)
}

// Shutdown gracefully shuts down the server: it refuses every new command with
// ErrServerGone, waits for the running ones to reply, then closes the listener and
// the connections. If the provided context expires while commands are still running,
// the connections are closed anyway and Shutdown returns the context's error,
// otherwise it returns any error returned from closing the Server's underlying
// Listener(s).
func (s *Server) Shutdown(ctx context.Context) error {
	select {
	case <-s.ctx.Done():
		// It's already closed.
		return nil
	default:
	}

	s.cancel()

	if s.server == nil {
		// There is nothing to close.
		return nil
	}

	// Closing the server closes its connections, so the replies come first.
	latestError := s.gate.close(ctx)
	if latestError != nil {
		s.log.V(2).Printf("[ERROR] Closing the TCP server with commands still running: %v", latestError)
	}

	if err := s.server.Close(); err != nil {
		// redcon returns "not serving" when Close lands before Serve has
		// stored the listener; that Close is a no-op and would leave the
		// serve loop running forever. The raw listener close below covers
		// that window, so this error is informational only.
		s.log.V(2).Printf("[WARN] Failed to close the TCP server: %v", err)
	}

	if s.listener != nil {
		// Closing the raw listener makes the serve loop return no matter
		// which side of redcon's startup window we are on. When s.server.Close
		// succeeded it already closed this listener; tolerate that.
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.log.V(2).Printf("[ERROR] Failed to close listener: %v", err)
			latestError = err
		}
	}

	// Await the serve loop's exit; the remaining components of the TCP
	// server are closed after the listener. The context bounds the wait so
	// Shutdown can never block forever.
	select {
	case <-s.stopped:
	case <-ctx.Done():
		s.log.V(2).Printf("[ERROR] Context has an error: %v", ctx.Err())
		return ctx.Err()
	}

	return latestError
}

// getServer makes a redCon server based upon the configuration
func (s *Server) getServer(addr string) ConServer {
	handler := s.mux.ServeRESP
	acceptFn := func(conn redcon.Conn) bool {
		ConnectionsTotal.Increase(1)
		CurrentConnections.Increase(1)
		return true
	}
	closeFn := func(conn redcon.Conn, err error) {
		CurrentConnections.Increase(-1)
	}
	if s.config.TLS != nil {
		return redcon.NewServerTLS(addr, handler, acceptFn, closeFn, s.config.TLS)
	}
	return redcon.NewServer(addr, handler, acceptFn, closeFn)
}

// listenerWrapper create an instance of ListenerWrapper based upon the configuration
func (s *Server) listenerWrapper(addr string) (*ListenerWrapper, error) {
	var (
		listener net.Listener
		err      error
	)

	switch {
	case s.config.TLS != nil:
		listener, err = tls.Listen("tcp", addr, s.config.TLS)
	default:
		listener, err = net.Listen("tcp", addr)
	}

	if err != nil {
		return nil, err
	}

	return &ListenerWrapper{
		Listener:        listener,
		keepAlivePeriod: s.config.KeepAlivePeriod,
		gate:            s.gate,
	}, nil
}
