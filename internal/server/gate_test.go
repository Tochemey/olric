/*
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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"

	"github.com/tochemey/olric/internal/protocol"
)

func TestServer_Drain(t *testing.T) {
	s := newServer(t)
	rdb := newNoRetryClient(t, s)
	ctx := context.Background()

	reply := func(conn redcon.Conn, _ redcon.Command) { conn.WriteString(protocol.StatusOK) }
	s.ServeMux().HandleFunc(protocol.DMap.Put, reply)
	s.ServeMux().HandleFunc(protocol.Internal.MoveFragment, reply)

	for command := range servedWhileDraining {
		s.ServeMux().HandleFunc(command, reply)
	}

	s.ServeMux().HandleFunc(protocol.DMap.Destroy, reply)

	release, unblock := newRelease(t)
	running := blockingCommand(t, s, rdb, protocol.DMap.Get, release)

	drained := make(chan error, 1)
	go func() {
		drained <- s.Drain(ctx)
	}()

	require.Eventually(t, func() bool {
		return s.gate.phase.Load() == phaseDraining
	}, 5*time.Second, time.Millisecond)

	for _, command := range []string{protocol.DMap.Put, protocol.Internal.MoveFragment} {
		err := rdb.Do(ctx, command).Err()
		require.ErrorIs(t, protocol.ConvertError(err), protocol.ErrServerGone, command)
	}

	// On a connection opened while draining as well: the handshake of a client
	// must not be refused.
	fresh := newNoRetryClient(t, s)
	for command := range servedWhileDraining {
		require.NoError(t, fresh.Do(ctx, command).Err(), command)
	}

	// The part of a Destroy that runs on this member is served, a client's
	// Destroy of the whole DMap is not.
	require.NoError(t, fresh.Process(ctx, protocol.NewDestroy("mydmap").SetLocal().Command(ctx)))
	err := fresh.Process(ctx, protocol.NewDestroy("mydmap").Command(ctx))
	require.ErrorIs(t, protocol.ConvertError(err), protocol.ErrServerGone)

	select {
	case err := <-drained:
		t.Fatalf("Drain returned with a command running: %v", err)
	default:
	}

	unblock()
	require.NoError(t, <-drained)
	require.NoError(t, <-running)
}

func TestServer_Drain_ContextExpired(t *testing.T) {
	s := newServer(t)
	release, unblock := newRelease(t)
	running := blockingCommand(t, s, newNoRetryClient(t, s), protocol.DMap.Get, release)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, s.Drain(ctx), context.DeadlineExceeded)

	unblock()
	require.NoError(t, <-running)
}

// A command that is served while draining must not hold the drain back: other
// members keep sending them, so the drain might never end.
func TestServer_Drain_DoesNotWaitForExemptCommands(t *testing.T) {
	s := newServer(t)
	release, unblock := newRelease(t)
	running := blockingCommand(t, s, newNoRetryClient(t, s), protocol.DMap.PutEntry, release)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, s.Drain(ctx))

	unblock()
	require.NoError(t, <-running)
}

// A pipeline is read at once and its replies are written at once, so the
// commands that ran before the drain keep their replies and the ones after it
// are refused.
func TestServer_Drain_Pipeline(t *testing.T) {
	s := newServer(t)
	rdb := newNoRetryClient(t, s)
	ctx := context.Background()

	entered := make(chan struct{})
	release, unblock := newRelease(t)
	s.ServeMux().HandleFunc(protocol.DMap.Get, func(conn redcon.Conn, _ redcon.Command) {
		close(entered)
		<-release
		conn.WriteString(protocol.StatusOK)
	})
	s.ServeMux().HandleFunc(protocol.DMap.Put, func(conn redcon.Conn, _ redcon.Command) {
		conn.WriteString(protocol.StatusOK)
	})

	pipe := rdb.Pipeline()
	first := pipe.Do(ctx, protocol.DMap.Get)
	second := pipe.Do(ctx, protocol.DMap.Put)

	executed := make(chan struct{})
	go func() {
		defer close(executed)
		_, _ = pipe.Exec(ctx)
	}()
	<-entered

	done := make(chan error, 1)
	go func() {
		done <- s.Shutdown(ctx)
	}()

	require.Eventually(t, func() bool {
		return s.gate.phase.Load() == phaseClosed
	}, 5*time.Second, time.Millisecond)

	unblock()
	<-executed
	require.NoError(t, <-done)
	require.NoError(t, first.Err())
	require.ErrorIs(t, protocol.ConvertError(second.Err()), protocol.ErrServerGone)
}
