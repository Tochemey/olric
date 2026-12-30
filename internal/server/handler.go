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
	"fmt"

	"github.com/tidwall/redcon"

	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/util"
)

// preconditionExempt lists the internal commands served regardless of the
// node's operability precondition, see Handler.ServeRESP.
var preconditionExempt = map[string]struct{}{
	protocol.Internal.UpdateRouting: {},
	protocol.Internal.LengthOfPart:  {},
	protocol.PubSub.PublishInternal: {},
}

type ServeMuxWrapper struct {
	mux     *ServeMux
	gate    *commandGate
	precond func(conn redcon.Conn, cmd redcon.Command) bool
}

// The HandlerFunc type is an adapter to allow the use of
// ordinary functions as RESP handlers. If f is a function
// with the appropriate signature, HandlerFunc(f) is a
// Handler that calls f.
type HandlerFunc func(conn redcon.Conn, cmd redcon.Command)

type Handler struct {
	handler func(conn redcon.Conn, cmd redcon.Command)
	precond func(conn redcon.Conn, cmd redcon.Command) bool
	gate    *commandGate
	// whileDraining is set for the commands in servedWhileDraining.
	whileDraining bool
}

// serve runs the handler if the server still accepts the command, and replies
// with ErrServerGone otherwise. It comes after the precondition, so a member that
// is not operable replies with the reason for that, also while it shuts down.
func (x Handler) serve(conn redcon.Conn, cmd redcon.Command) {
	if !x.gate.admit(conn, x.whileDraining || isLocalDestroy(cmd)) {
		protocol.WriteError(conn, protocol.ErrServerGone)
		return
	}

	x.handler(conn, cmd)
}

// ServeRESP calls f(w, r)
func (h Handler) ServeRESP(conn redcon.Conn, cmd redcon.Command) {
	CommandsTotal.Increase(1)

	if len(cmd.Args) == 0 {
		// A client may form a bad message, prevent panicking.
		h.serve(conn, cmd)
		return
	}
	command := util.BytesToString(cmd.Args[0])
	if command == "pubsub" || command == "PUBSUB" {
		command = fmt.Sprintf("%s %s", command, util.BytesToString(cmd.Args[1]))
	}
	// Internal plumbing that must be served while the node is not operable
	// yet: the routing table push that makes it operable, the key count probe
	// other members run while installing that push, and the delivery of
	// cluster events to its local subscribers. None of them touches user
	// data, so the operability gate has nothing to protect.
	if _, exempt := preconditionExempt[command]; exempt {
		h.serve(conn, cmd)
		return
	}

	if h.precond == nil {
		// No precondition
		h.serve(conn, cmd)
		return
	}

	if h.precond(conn, cmd) {
		h.serve(conn, cmd)
	}
}

// HandleFunc registers the handler function for the given command.
func (m *ServeMuxWrapper) HandleFunc(command string, handler func(conn redcon.Conn, cmd redcon.Command)) {
	if handler == nil {
		panic("server: nil handler")
	}

	_, whileDraining := servedWhileDraining[command]
	m.mux.Handle(command, Handler{
		handler:       handler,
		precond:       m.precond,
		gate:          m.gate,
		whileDraining: whileDraining,
	})
}
