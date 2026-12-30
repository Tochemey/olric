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

package olric

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tochemey/olric/internal/dmap"
	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/pkg/flog"
)

type currentCursor struct {
	primary uint64
	replica uint64
}

// incompletePartition is a partition that was scanned without the copy of a
// skipped owner: the route it was scanned with and the keys found.
type incompletePartition struct {
	partID uint64
	route  Route
	keys   map[string]struct{}
}

// ClusterIterator implements distributed query on DMaps.
type ClusterIterator struct {
	mtx             sync.Mutex // protects pos and page
	routingTableMtx sync.Mutex // protects routingTable and partitionCount

	logger        *flog.Logger
	dm            *ClusterDMap
	clusterClient *ClusterClient
	pos           int
	page          []string
	// route holds the owners of the current partition still to be scanned, and
	// loadedRoute the route as the routing table had it.
	route          *Route
	loadedRoute    Route
	partitionKeys  map[string]struct{}
	cursors        map[uint64]map[string]*currentCursor
	partID         uint64 // current partition id
	routingTable   RoutingTable
	partitionCount uint64
	config         *dmap.ScanConfig
	scanner        func() error
	// unreachable holds the owners a scan command could not reach during this
	// scan. They are skipped for the rest of the scan instead of being dialed
	// again for every partition they own; their keys are read from the other
	// copies of each partition.
	unreachable map[string]struct{}
	// scanned counts the partitions scanned once.
	scanned uint64
	// ownerSkipped is set when an owner of the current partition was skipped.
	// Such partitions are collected in incomplete, and moved to stale to be
	// checked, see nextStalePartition.
	ownerSkipped bool
	incomplete   []incompletePartition
	stale        []incompletePartition
	wg           sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc
}

// loadRoute loads the current partition's route from the routing table. It
// reports false when the partition is missing (e.g. a transiently incomplete
// table during a coordinator change): the library must never panic mid-scan,
// so callers treat that as the end of the iteration.
func (i *ClusterIterator) loadRoute() bool {
	i.routingTableMtx.Lock()
	defer i.routingTableMtx.Unlock()

	route, ok := i.routingTable[i.partID]
	if !ok {
		i.logger.V(2).Printf("[ERROR] PartID: %d could not be found in the routing table", i.partID)
		return false
	}
	// The slices are copied as well: scanned owners are removed from them.
	i.route = &Route{
		PrimaryOwners: slices.Clone(route.PrimaryOwners),
		ReplicaOwners: slices.Clone(route.ReplicaOwners),
	}

	i.loadedRoute = route
	i.ownerSkipped = false
	return true
}

func (i *ClusterIterator) updateCursor(owner string, cursor uint64) {
	if _, ok := i.cursors[i.partID]; !ok {
		i.cursors[i.partID] = make(map[string]*currentCursor)
	}
	cc, ok := i.cursors[i.partID][owner]
	if !ok {
		cc = &currentCursor{}
		if i.config.Replica {
			cc.replica = cursor
		} else {
			cc.primary = cursor
		}
		i.cursors[i.partID][owner] = cc
		return
	}

	if i.config.Replica {
		cc.replica = cursor
	} else {
		cc.primary = cursor
	}
	i.cursors[i.partID][owner] = cc
}

func (i *ClusterIterator) loadCursor(owner string) uint64 {
	if _, ok := i.cursors[i.partID]; !ok {
		return 0
	}
	cc, ok := i.cursors[i.partID][owner]
	if !ok {
		return 0
	}
	if i.config.Replica {
		return cc.replica
	}
	return cc.primary
}

func (i *ClusterIterator) updateIterator(keys []string, cursor uint64, owner string) {
	for _, key := range keys {
		if _, ok := i.partitionKeys[key]; !ok {
			i.page = append(i.page, key)
			i.partitionKeys[key] = struct{}{}
		}
	}
	i.updateCursor(owner, cursor)
}

// getOwners returns the owners of the current partition that are still to be
// scanned, of the kind the scan is at.
func (x *ClusterIterator) getOwners() []string {
	if x.config.Replica {
		return x.route.ReplicaOwners
	}

	return x.route.PrimaryOwners
}

func (i *ClusterIterator) removeScannedOwner(idx int) {
	if i.config.Replica {
		if len(i.route.ReplicaOwners) > 0 && len(i.route.ReplicaOwners) > idx {
			i.route.ReplicaOwners = append(i.route.ReplicaOwners[:idx], i.route.ReplicaOwners[idx+1:]...)
		}
	} else {
		if len(i.route.PrimaryOwners) > 0 && len(i.route.PrimaryOwners) > idx {
			i.route.PrimaryOwners = append(i.route.PrimaryOwners[:idx], i.route.PrimaryOwners[idx+1:]...)
		}
	}
}

// scanOnOwners runs one scan step of the current partition on the first owner of
// the route, which leaves the route once its copy is scanned. An owner that
// cannot be reached is skipped for the rest of the scan, so one dead member does
// not end the whole scan; any other error is returned.
func (x *ClusterIterator) scanOnOwners() error {
	owners := x.getOwners()
	if len(owners) == 0 {
		return nil
	}

	owner := owners[0]
	if x.isUnreachable(owner) {
		x.skipOwner()
		return nil
	}

	// Build a scan command here
	s := protocol.NewScan(x.partID, x.dm.Name(), x.loadCursor(owner))
	if x.config.HasCount {
		s.SetCount(x.config.Count)
	}
	if x.config.HasMatch {
		s.SetMatch(x.config.Match)
	}
	if x.config.Replica {
		s.SetReplica()
	}

	scanCmd := s.Command(x.ctx)
	// Fetch a Redis client for the given owner.
	rc := x.clusterClient.client.Get(owner)
	err := rc.Process(x.ctx, scanCmd)
	if err != nil {
		if !x.markUnreachable(owner, err) {
			return err
		}

		x.skipOwner()
		return nil
	}

	keys, newCursor, err := scanCmd.Result()
	if err != nil {
		return err
	}

	x.updateIterator(keys, newCursor, owner)
	if newCursor == 0 {
		x.removeScannedOwner(0)
	}

	return nil
}

// skipOwner drops the first owner of the route without scanning its copy.
func (x *ClusterIterator) skipOwner() {
	x.ownerSkipped = true
	x.removeScannedOwner(0)
}

// nextPartition moves on to the next partition to scan. It reports false when
// there is none left.
func (x *ClusterIterator) nextPartition() bool {
	if x.ownerSkipped {
		x.incomplete = append(x.incomplete, incompletePartition{
			partID: x.partID,
			route:  x.loadedRoute,
			keys:   x.partitionKeys,
		})
		x.ownerSkipped = false
	}

	x.routingTableMtx.Lock()
	partitionCount := x.partitionCount
	x.routingTableMtx.Unlock()

	if x.scanned < partitionCount {
		x.scanned++
	}

	if x.scanned < partitionCount {
		x.partID = x.scanned
		return x.reset()
	}

	return x.nextStalePartition()
}

// nextStalePartition moves on to the next partition that must be scanned again,
// once every partition has been scanned: an owner of it was skipped and it has
// another route by now, so the copy that replaces the skipped one may have moved
// before it was read, for instance from the backup to the primary partition of
// the same member. The coordinator updates its own table before it sends it to
// the others, so an unchanged route means that no copy had moved. One fetch of
// the table serves all the partitions, since it can be slow while a member is
// unreachable.
func (x *ClusterIterator) nextStalePartition() bool {
	for {
		if len(x.stale) == 0 {
			if len(x.incomplete) == 0 {
				// Nothing is left to scan, also for a later call.
				x.route = &Route{}
				return false
			}

			if err := x.fetchRoutingTable(); err != nil {
				x.logger.V(2).Printf("[ERROR] Failed to check the partitions scanned without one of their owners: %s", err)
				return false
			}

			x.stale, x.incomplete = x.incomplete, nil
		}

		partition := x.stale[0]
		x.stale = x.stale[1:]
		x.partID = partition.partID

		if !x.reset() {
			return false
		}

		sameRoute := slices.Equal(partition.route.PrimaryOwners, x.loadedRoute.PrimaryOwners) &&
			slices.Equal(partition.route.ReplicaOwners, x.loadedRoute.ReplicaOwners)
		if !sameRoute {
			// The keys already returned are not returned again.
			x.partitionKeys = partition.keys
			delete(x.cursors, x.partID)
			return true
		}
	}
}

// isUnreachable reports whether a scan command could not reach owner earlier
// in this scan.
func (x *ClusterIterator) isUnreachable(owner string) bool {
	_, ok := x.unreachable[owner]
	return ok
}

// markUnreachable records owner as unreachable for the rest of this scan when
// err shows that the scan command never ran on it: the dial failed, the
// owner's connection pool was closed because it left the cluster, or the owner
// refused the command because it is shutting down. Such an
// owner may have died before memberlist confirmed its departure; its keys are
// still read from the other copies of each partition. It reports false, and
// records nothing, for any other error or once the scan's context is done.
func (x *ClusterIterator) markUnreachable(owner string, err error) bool {
	if x.ctx.Err() != nil {
		return false
	}

	var opErr *net.OpError
	dialFailed := errors.As(err, &opErr) && opErr.Op == "dial"
	refused := errors.Is(protocol.ConvertError(err), protocol.ErrServerGone)
	if !dialFailed && !refused && !errors.Is(err, redis.ErrClosed) {
		return false
	}

	x.logger.V(3).Printf("[WARN] Skipping unreachable owner %s for the rest of the scan: %v", owner, err)
	x.unreachable[owner] = struct{}{}
	return true
}

func (i *ClusterIterator) resetPage() {
	if len(i.page) != 0 {
		i.page = []string{}
	}
	i.pos = 0
}

// fetchData runs one scan step on one copy of the current partition. The copies
// are read one after the other, in the direction the balancer moves them: the
// replicas before the primaries, since a backup is promoted to primary, and the
// previous owners before the current one. A key that moves during the scan is
// then found in one place or the other.
func (x *ClusterIterator) fetchData() error {
	x.config.Replica = len(x.route.ReplicaOwners) > 0
	return x.scanner()
}

func (i *ClusterIterator) reset() bool {
	i.partitionKeys = make(map[string]struct{})
	i.resetPage()
	return i.loadRoute()
}

func (i *ClusterIterator) next() bool {
	if len(i.page) != 0 {
		i.pos++
		if i.pos <= len(i.page) {
			return true
		}
	}

	i.resetPage()

	for {
		if err := i.fetchData(); err != nil {
			i.logger.V(2).Printf("[ERROR] Failed to fetch data: %s", err)
			return false
		}
		if len(i.page) != 0 {
			// We have data on the page to read. Stop the iteration.
			break
		}

		if len(i.route.PrimaryOwners) == 0 && len(i.route.ReplicaOwners) == 0 {
			// We completed scanning all the owners. Stop the iteration.
			break
		}
	}

	if len(i.page) == 0 && len(i.route.PrimaryOwners) == 0 && len(i.route.ReplicaOwners) == 0 {
		if !i.nextPartition() {
			return false
		}

		return i.next()
	}
	i.pos = 1
	return true
}

// Next returns true if there is more key in the iterator implementation.
// Otherwise, it returns false
func (i *ClusterIterator) Next() bool {
	i.mtx.Lock()
	defer i.mtx.Unlock()

	select {
	case <-i.ctx.Done():
		return false
	default:
	}

	return i.next()
}

// Key returns a key name from the distributed map.
func (i *ClusterIterator) Key() string {
	i.mtx.Lock()
	defer i.mtx.Unlock()

	var key string
	if i.pos > 0 && i.pos <= len(i.page) {
		key = i.page[i.pos-1]
	}
	return key
}

func (i *ClusterIterator) fetchRoutingTablePeriodically() {
	defer i.wg.Done()

	for {
		select {
		case <-i.ctx.Done():
			return
		case <-time.After(time.Second):
			if err := i.fetchRoutingTable(); err != nil {
				// Retryable: the next tick picks the table up. See the sibling
				// refresher on ClusterClient for why this is not error-grade.
				i.logger.V(2).Printf("[ERROR] Failed to fetch the latest version of the routing table: %s", err)
			}
		}
	}
}

func (i *ClusterIterator) fetchRoutingTable() error {
	routingTable, err := i.clusterClient.RoutingTable(i.ctx)
	if err != nil {
		return err
	}

	i.routingTableMtx.Lock()
	defer i.routingTableMtx.Unlock()

	// Partition count is a constant, actually. It has to be greater than zero.
	i.partitionCount = uint64(len(routingTable))
	i.routingTable = routingTable
	return nil
}

// Close stops the iteration and releases allocated resources.
func (i *ClusterIterator) Close() {
	select {
	case <-i.ctx.Done():
		return
	default:
	}

	i.cancel()

	// await for routing table updater
	i.wg.Wait()
}
