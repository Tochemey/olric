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
	"strings"
	"sync/atomic"
	"time"

	"github.com/tidwall/redcon"

	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/util"
)

const (
	// inFlightPollInterval is how often a drain checks whether the commands in
	// flight have finished.
	inFlightPollInterval = 10 * time.Millisecond

	// phaseServing, phaseDraining and phaseClosed are the phases of a
	// commandGate, in the order a server goes through them.
	phaseServing  int32 = 0
	phaseDraining int32 = 1
	phaseClosed   int32 = 2
)

// servedWhileDraining lists the commands a draining server keeps serving,
// because the rest of the cluster still counts on this member until it has
// left: the replica reads and writes, whose refusal would fail a write on a
// healthy partition owner, the routing table exchange, the delivery of cluster
// events, and the cluster metadata clients need to find the other members.
// MoveFragment is left out on purpose: a fragment accepted now would be lost
// with this member, while a refused one stays with its sender. DM.DESTROY is
// served in its local form only, see isLocalDestroy.
var servedWhileDraining = map[string]struct{}{
	protocol.DMap.GetEntry:          {},
	protocol.DMap.PutEntry:          {},
	protocol.DMap.DelEntry:          {},
	protocol.Internal.UpdateRouting: {},
	protocol.Internal.FetchRouting:  {},
	protocol.Internal.RebalanceAck:  {},
	protocol.Internal.LengthOfPart:  {},
	protocol.PubSub.PublishInternal: {},
	protocol.Cluster.RoutingTable:   {},
	protocol.Cluster.Members:        {},
}

// isLocalDestroy reports whether cmd asks this member to destroy its own copies
// of a DMap, which is how a member runs Destroy on every member, itself
// included. A draining member still serves it: refusing it would fail the
// Destroy, and the replica reads it serves would return the destroyed keys.
func isLocalDestroy(cmd redcon.Command) bool {
	if len(cmd.Args) != 3 || !strings.EqualFold(util.BytesToString(cmd.Args[0]), protocol.DMap.Destroy) {
		return false
	}

	destroyCmd, err := protocol.ParseDestroyCommand(cmd)
	return err == nil && destroyCmd.Local
}

// commandGate decides whether a command may run and tracks the ones that do,
// so that the server can stop without cutting a reply off. A command is in
// flight until its reply has been written to the network, which redcon does
// after the handler returned; the connection signals it by reading again or by
// closing, see ConnWrapper.settle.
type commandGate struct {
	phase atomic.Int32

	// drainable counts the connections with a command in flight that a
	// draining server refuses.
	drainable atomic.Int64

	// exempt counts the connections with a command in flight that a draining
	// server still serves. Counted apart, because other members keep sending
	// these commands and a drain waiting for them might never end.
	exempt atomic.Int64
}

// admit reports whether a command received on conn may run, and marks the
// connection busy when it may. The connection is counted before the phase is
// read, while a drain sets the phase before it reads the count, so a command is
// either waited for or refused.
func (x *commandGate) admit(conn redcon.Conn, whileDraining bool) bool {
	cw := conn.NetConn().(*ConnWrapper)
	count, busy, last := &x.drainable, &cw.drainableBusy, phaseServing
	if whileDraining {
		count, busy, last = &x.exempt, &cw.exemptBusy, phaseDraining
	}

	// Already busy with an earlier command of the same pipeline otherwise.
	marked := busy.CompareAndSwap(false, true)
	if marked {
		count.Add(1)
	}

	if x.phase.Load() <= last {
		return true
	}

	if marked && busy.CompareAndSwap(true, false) {
		count.Add(-1)
	}

	return false
}

// drain refuses the commands a draining server does not serve from now on and
// waits, within ctx, for the ones in flight.
func (x *commandGate) drain(ctx context.Context) error {
	x.phase.CompareAndSwap(phaseServing, phaseDraining)
	return waitForZero(ctx, &x.drainable)
}

// close refuses every command from now on and waits, within ctx, for the ones
// in flight.
func (x *commandGate) close(ctx context.Context) error {
	x.phase.Store(phaseClosed)
	if err := waitForZero(ctx, &x.drainable); err != nil {
		return err
	}

	return waitForZero(ctx, &x.exempt)
}

// waitForZero returns nil once count is zero, or the error of ctx when it is
// done first.
func waitForZero(ctx context.Context, count *atomic.Int64) error {
	if count.Load() == 0 {
		return nil
	}

	ticker := time.NewTicker(inFlightPollInterval)
	defer ticker.Stop()

	for count.Load() > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}

	return nil
}
