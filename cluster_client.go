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
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tochemey/olric/config"
	"github.com/tochemey/olric/hasher"
	"github.com/tochemey/olric/internal/bufpool"
	"github.com/tochemey/olric/internal/cluster/partitions"
	"github.com/tochemey/olric/internal/discovery"
	"github.com/tochemey/olric/internal/dmap"
	"github.com/tochemey/olric/internal/kvstore/entry"
	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/resp"
	"github.com/tochemey/olric/internal/server"
	"github.com/tochemey/olric/pkg/flog"
	"github.com/tochemey/olric/pkg/storage"
	"github.com/tochemey/olric/stats"
)

var pool = bufpool.New()

// DefaultRoutingTableFetchInterval is the default value of RoutingTableFetchInterval. ClusterClient implementation
// fetches the routing table from the cluster to route requests to the right partition.
const DefaultRoutingTableFetchInterval = time.Minute

type ClusterLockContext struct {
	key   string
	token string
	dm    *ClusterDMap
}

// ClusterDMap implements a client for DMaps.
type ClusterDMap struct {
	name          string
	newEntry      func() storage.Entry
	config        *dmapConfig
	client        *server.Client
	clusterClient *ClusterClient
}

// Name exposes name of the DMap.
func (dm *ClusterDMap) Name() string {
	return dm.name
}

func processProtocolError(err error) error {
	if err == nil {
		return nil
	}
	if err == redis.Nil {
		return ErrKeyNotFound
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		opErr := err.(*net.OpError)
		return fmt.Errorf("%s %s %s: %w", opErr.Op, opErr.Net, opErr.Addr, ErrConnRefused)
	}
	// A departing owner's connection pool is closed on NodeLeave
	// (server.Client.Close) while an in-flight request may already hold its
	// go-redis client, so the command fails with "redis: client is closed".
	// Like a refused dial, this is a transient failover condition rather than a
	// hard error: surface it as ErrConnRefused so callers refresh their metadata
	// and retry against the promoted owner instead of failing the operation.
	if errors.Is(err, redis.ErrClosed) {
		return fmt.Errorf("%s: %w", err.Error(), ErrConnRefused)
	}
	// A remote node may relay a raw dial error after forwarding a request to a
	// partition owner that just died. Only the text survives the RESP
	// round-trip, so classify it by message to keep such errors retryable.
	if msg := err.Error(); strings.HasSuffix(msg, "connection refused") {
		return fmt.Errorf("%s%w", strings.TrimSuffix(msg, "connection refused"), ErrConnRefused)
	}
	return convertDMapError(protocol.ConvertError(err))
}

// processOnAnyMember runs cmd, which any cluster member can answer, against the
// next address of the client's round-robin rotation. When the picked member
// cannot be reached, because its dial is refused or its pool was closed, the
// command was never sent, so it moves on to the next address, at most once per
// address in the rotation. A departed member stays in the rotation of a
// standalone ClusterClient until the next routing table tick prunes it; without
// this, every call that landed on it failed although live members could answer.
// A pick error is returned as is and a process error through processProtocolError.
func processOnAnyMember(ctx context.Context, client *server.Client, cmd redis.Cmder) error {
	attempts := max(len(client.Addresses()), 1)

	var err error
	for range attempts {
		var rc *redis.Client
		rc, err = client.Pick()
		if err != nil {
			return err
		}

		cmd.SetErr(nil)
		err = rc.Process(ctx, cmd)
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, redis.ErrClosed) {
			break
		}
	}

	return processProtocolError(err)
}

func (dm *ClusterDMap) writePutCommand(c *dmap.PutConfig, key string, value []byte) *protocol.Put {
	cmd := protocol.NewPut(dm.name, key, value)
	switch {
	case c.HasEX:
		cmd.SetEX(c.EX.Seconds())
	case c.HasPX:
		cmd.SetPX(c.PX.Milliseconds())
	case c.HasEXAT:
		cmd.SetEXAT(c.EXAT.Seconds())
	case c.HasPXAT:
		cmd.SetPXAT(c.PXAT.Milliseconds())
	}

	switch {
	case c.HasNX:
		cmd.SetNX()
	case c.HasXX:
		cmd.SetXX()
	}

	return cmd
}

func (cl *ClusterClient) clientByPartID(partID uint64) (*redis.Client, error) {
	raw := cl.routingTable.Load()
	if raw == nil {
		return nil, fmt.Errorf("routing table is empty")
	}

	routingTable, ok := raw.(RoutingTable)
	if !ok {
		return nil, fmt.Errorf("routing table is corrupt")
	}

	route := routingTable[partID]
	if len(route.PrimaryOwners) == 0 {
		return nil, fmt.Errorf("primary owners list for %d is empty", partID)
	}

	primaryOwner := route.PrimaryOwners[len(route.PrimaryOwners)-1]
	return cl.client.Get(primaryOwner), nil
}

func (cl *ClusterClient) smartPick(dmap, key string) (*redis.Client, error) {
	hkey := partitions.HKey(cl.config.hasher, dmap, key)
	partID := hkey % cl.partitionCount
	return cl.clientByPartID(partID)
}

// Put sets the value for the given key. It overwrites any previous value for
// that key, and it's thread-safe. The key has to be a string. value type is arbitrary.
// It is safe to modify the contents of the arguments after Put returns but not before.
func (dm *ClusterDMap) Put(ctx context.Context, key string, value any, options ...PutOption) error {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return err
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	err = enc.Encode(value)
	if err != nil {
		return err
	}

	var pc dmap.PutConfig
	for _, opt := range options {
		opt(&pc)
	}
	putCmd := dm.writePutCommand(&pc, key, valueBuf.Bytes())
	cmd := putCmd.Command(ctx)

	err = rc.Process(ctx, cmd)
	if err != nil {
		return processProtocolError(err)
	}
	return processProtocolError(cmd.Err())
}

func (dm *ClusterDMap) makeGetResponse(cmd *redis.StringCmd) (*GetResponse, error) {
	raw, err := cmd.Bytes()
	if err != nil {
		return nil, processProtocolError(err)
	}

	e := dm.newEntry()
	e.Decode(raw)
	return &GetResponse{
		entry: e,
	}, nil
}

// Get gets the value for the given key. It returns ErrKeyNotFound if the DB
// does not contain the key. It's thread-safe. It is safe to modify the contents
// of the returned value. See GetResponse for the details.
func (dm *ClusterDMap) Get(ctx context.Context, key string) (*GetResponse, error) {
	cmd := protocol.NewGet(dm.name, key).SetRaw().Command(ctx)
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return nil, err
	}
	err = rc.Process(ctx, cmd)
	if err != nil {
		return nil, processProtocolError(err)
	}
	return dm.makeGetResponse(cmd)
}

// Delete deletes values for the given keys. Delete will not return error
// if key doesn't exist. It's thread-safe. It is safe to modify the contents
// of the argument after Delete returns.
func (dm *ClusterDMap) Delete(ctx context.Context, keys ...string) (int, error) {
	cmd := protocol.NewDel(dm.name, keys...).Command(ctx)
	if err := processOnAnyMember(ctx, dm.client, cmd); err != nil {
		return 0, err
	}

	res, err := cmd.Uint64()
	if err != nil {
		return 0, processProtocolError(cmd.Err())
	}
	return int(res), nil
}

// Incr atomically increments the key by delta. The return value is the new value
// after being incremented or an error.
func (dm *ClusterDMap) Incr(ctx context.Context, key string, delta int) (int, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return 0, err
	}

	cmd := protocol.NewIncr(dm.name, key, delta).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return 0, processProtocolError(err)
	}
	res, err := cmd.Uint64()
	if err != nil {
		return 0, processProtocolError(cmd.Err())
	}
	return int(res), nil
}

// Decr atomically decrements the key by delta. The return value is the new value
// after being decremented or an error.
func (dm *ClusterDMap) Decr(ctx context.Context, key string, delta int) (int, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return 0, err
	}

	cmd := protocol.NewDecr(dm.name, key, delta).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return 0, processProtocolError(err)
	}
	res, err := cmd.Uint64()
	if err != nil {
		return 0, processProtocolError(cmd.Err())
	}
	return int(res), nil
}

// GetPut atomically sets the key to value and returns the old value stored at key. It returns nil if there is no
// previous value.
func (dm *ClusterDMap) GetPut(ctx context.Context, key string, value interface{}) (*GetResponse, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return nil, err
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	err = enc.Encode(value)
	if err != nil {
		return nil, err
	}

	cmd := protocol.NewGetPut(dm.name, key, valueBuf.Bytes()).SetRaw().Command(ctx)
	err = rc.Process(ctx, cmd)
	err = processProtocolError(err)
	if err != nil {
		// First try to set a key/value with GetPut
		if err == ErrKeyNotFound {
			return nil, nil
		}
		return nil, err
	}

	raw, err := cmd.Bytes()
	if err != nil {
		return nil, processProtocolError(err)
	}

	e := dm.newEntry()
	e.Decode(raw)
	return &GetResponse{
		entry: e,
	}, nil
}

// writeCompareAndSwapCommand builds the DM.CAS command for a compare-and-swap
// of key, carrying the expiry options of c.
func (x *ClusterDMap) writeCompareAndSwapCommand(c *dmap.PutConfig, key string, expected, value []byte) *protocol.CompareAndSwap {
	cmd := protocol.NewCompareAndSwap(x.name, key, expected, value)
	switch {
	case c.HasEX:
		cmd.SetEX(c.EX.Seconds())
	case c.HasPX:
		cmd.SetPX(c.PX.Milliseconds())
	case c.HasEXAT:
		cmd.SetEXAT(c.EXAT.Seconds())
	case c.HasPXAT:
		cmd.SetPXAT(c.PXAT.Milliseconds())
	}

	return cmd
}

// CompareAndSwap atomically sets the key to value only when the key holds
// expected. See DMap.CompareAndSwap for the details.
func (x *ClusterDMap) CompareAndSwap(ctx context.Context, key string, expected []byte, value any, options ...PutOption) (bool, *GetResponse, error) {
	rc, err := x.clusterClient.smartPick(x.name, key)
	if err != nil {
		return false, nil, err
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	if err := enc.Encode(value); err != nil {
		return false, nil, err
	}

	var pc dmap.PutConfig
	for _, opt := range options {
		opt(&pc)
	}

	cmd := x.writeCompareAndSwapCommand(&pc, key, expected, valueBuf.Bytes()).Command(ctx)
	if err := rc.Process(ctx, cmd); err != nil {
		return false, nil, processProtocolError(err)
	}

	items, err := cmd.Slice()
	if err != nil {
		return false, nil, processProtocolError(err)
	}

	swapped, raw, err := protocol.ParseCompareAndSwapReply(items)
	if err != nil {
		return false, nil, err
	}

	if raw == nil {
		return swapped, nil, nil
	}

	current := x.newEntry()
	current.Decode(raw)
	return swapped, &GetResponse{entry: current}, nil
}

// IncrByFloat atomically increments the key by delta. The return value is the new value
// after being incremented or an error.
func (dm *ClusterDMap) IncrByFloat(ctx context.Context, key string, delta float64) (float64, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return 0, err
	}

	cmd := protocol.NewIncrByFloat(dm.name, key, delta).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return 0, processProtocolError(err)
	}
	res, err := cmd.Result()
	if err != nil {
		return 0, processProtocolError(cmd.Err())
	}
	return res, nil
}

// Expire updates the expiry for the given key. It returns ErrKeyNotFound if
// the DB does not contain the key. It's thread-safe.
func (dm *ClusterDMap) Expire(ctx context.Context, key string, timeout time.Duration) error {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return err
	}

	cmd := protocol.NewExpire(dm.name, key, timeout).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return processProtocolError(err)
	}
	return processProtocolError(cmd.Err())
}

// Lock sets a lock for the given key. Acquired lock is only for the key in
// this dmap.
//
// It returns immediately if it acquires the lock for the given key. Otherwise,
// it waits until deadline.
//
// You should know that the locks are approximate, and only to be used for
// non-critical purposes.
func (dm *ClusterDMap) Lock(ctx context.Context, key string, deadline time.Duration) (LockContext, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return nil, err
	}

	cmd := protocol.NewLock(dm.name, key, deadline.Seconds()).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return nil, processProtocolError(err)
	}

	token, err := cmd.Bytes()
	if err != nil {
		return nil, processProtocolError(err)
	}
	return &ClusterLockContext{
		key:   key,
		token: string(token),
		dm:    dm,
	}, nil
}

// LockWithTimeout sets a lock for the given key. If the lock is still unreleased
// the end of given period of time, it automatically releases the lock.
// Acquired lock is only for the key in this DMap.
//
// It returns immediately if it acquires the lock for the given key. Otherwise,
// it waits until deadline.
//
// You should know that the locks are approximate, and only to be used for
// non-critical purposes.
func (dm *ClusterDMap) LockWithTimeout(ctx context.Context, key string, timeout, deadline time.Duration) (LockContext, error) {
	rc, err := dm.clusterClient.smartPick(dm.name, key)
	if err != nil {
		return nil, err
	}

	cmd := protocol.NewLock(dm.name, key, deadline.Seconds()).SetPX(timeout.Milliseconds()).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return nil, processProtocolError(err)
	}

	token, err := cmd.Bytes()
	if err != nil {
		return nil, processProtocolError(err)
	}

	return &ClusterLockContext{
		key:   key,
		token: string(token),
		dm:    dm,
	}, nil
}

func (c *ClusterLockContext) Unlock(ctx context.Context) error {
	rc, err := c.dm.clusterClient.smartPick(c.dm.name, c.key)
	if err != nil {
		return err
	}
	cmd := protocol.NewUnlock(c.dm.name, c.key, c.token).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return processProtocolError(err)
	}
	return processProtocolError(cmd.Err())
}

func (c *ClusterLockContext) Lease(ctx context.Context, duration time.Duration) error {
	rc, err := c.dm.clusterClient.smartPick(c.dm.name, c.key)
	if err != nil {
		return err
	}
	cmd := protocol.NewLockLease(c.dm.name, c.key, c.token, duration.Seconds()).Command(ctx)
	err = rc.Process(ctx, cmd)
	if err != nil {
		return processProtocolError(err)
	}
	return processProtocolError(cmd.Err())
}

// Scan returns an iterator to loop over the keys.
//
// Available scan options:
//
// * Count
// * Match
func (dm *ClusterDMap) Scan(ctx context.Context, options ...ScanOption) (Iterator, error) {
	var sc dmap.ScanConfig
	for _, opt := range options {
		opt(&sc)
	}
	if sc.Count == 0 {
		sc.Count = DefaultScanCount
	}

	ictx, cancel := context.WithCancel(ctx)
	i := &ClusterIterator{
		dm:            dm,
		clusterClient: dm.clusterClient,
		config:        &sc,
		logger:        dm.clusterClient.logger,
		partitionKeys: make(map[string]struct{}),
		cursors:       make(map[uint64]map[string]*currentCursor),
		unreachable:   make(map[string]struct{}),
		ctx:           ictx,
		cancel:        cancel,
	}

	// Embedded iterator uses a slightly different scan function.
	i.scanner = i.scanOnOwners

	if err := i.fetchRoutingTable(); err != nil {
		cancel()
		return nil, err
	}
	// Load the route for the first partition (0) to scan.
	if !i.loadRoute() {
		cancel()
		return nil, fmt.Errorf("partID: %d could not be found in the routing table", i.partID)
	}

	i.wg.Add(1)
	go i.fetchRoutingTablePeriodically()

	return i, nil
}

// Destroy flushes the given DMap on the cluster. You should know that there
// is no global lock on DMaps. So if you call Put/PutEx and Destroy methods
// concurrently on the cluster, Put call may set new values to the DMap.
func (dm *ClusterDMap) Destroy(ctx context.Context) error {
	cmd := protocol.NewDestroy(dm.name).Command(ctx)
	if err := processOnAnyMember(ctx, dm.client, cmd); err != nil {
		return err
	}

	return processProtocolError(cmd.Err())
}

type ClusterClient struct {
	client         *server.Client
	config         *clusterClientConfig
	logger         *flog.Logger
	routingTable   atomic.Value
	partitionCount uint64
	wg             sync.WaitGroup
	ctx            context.Context
	cancel         context.CancelFunc

	// seeds holds the user-supplied addresses passed to NewClusterClient.
	// Stale-client pruning never touches them: a seed may be a load balancer
	// or DNS name that never appears on the member list yet must stay
	// dialable.
	seeds map[string]struct{}

	// closeOnce makes Close idempotent. A plain "is the context done?" check
	// followed by a cancel is a check-then-act race: two concurrent Close calls
	// can both fall through it.
	closeOnce sync.Once
	closeErr  error
}

// Ping sends a ping message to an Olric node. Returns PONG if message is empty,
// otherwise return a copy of the message as a bulk. This command is often used to test
// if a connection is still alive, or to measure latency.
func (cl *ClusterClient) Ping(ctx context.Context, addr, message string) (string, error) {
	pingCmd := protocol.NewPing()
	if message != "" {
		pingCmd.SetMessage(message)
	}
	cmd := pingCmd.Command(ctx)

	rc := cl.client.Get(addr)
	err := rc.Process(ctx, cmd)
	if err != nil {
		return "", processProtocolError(err)
	}
	err = processProtocolError(cmd.Err())
	if err != nil {
		return "", nil
	}

	return cmd.Result()
}

// RoutingTable returns the latest version of the routing table.
func (cl *ClusterClient) RoutingTable(ctx context.Context) (RoutingTable, error) {
	cmd := protocol.NewClusterRoutingTable().Command(ctx)
	if err := processOnAnyMember(ctx, cl.client, cmd); err != nil {
		return RoutingTable{}, err
	}

	if err := cmd.Err(); err != nil {
		return RoutingTable{}, processProtocolError(err)
	}

	result, err := cmd.Slice()
	if err != nil {
		return RoutingTable{}, processProtocolError(err)

	}
	return mapToRoutingTable(result)
}

// Stats returns stats.Stats with the given options.
func (cl *ClusterClient) Stats(ctx context.Context, address string, options ...StatsOption) (stats.Stats, error) {
	var cfg statsConfig
	for _, opt := range options {
		opt(&cfg)
	}

	statsCmd := protocol.NewStats()
	if cfg.CollectRuntime {
		statsCmd.SetCollectRuntime()
	}

	cmd := statsCmd.Command(ctx)
	rc := cl.client.Get(address)

	err := rc.Process(ctx, cmd)
	if err != nil {
		return stats.Stats{}, processProtocolError(err)
	}

	if err = cmd.Err(); err != nil {
		return stats.Stats{}, processProtocolError(err)
	}
	data, err := cmd.Bytes()
	if err != nil {
		return stats.Stats{}, processProtocolError(err)
	}
	var s stats.Stats
	err = json.Unmarshal(data, &s)
	if err != nil {
		return stats.Stats{}, processProtocolError(err)
	}
	return s, nil
}

// Members returns a thread-safe list of cluster members.
func (cl *ClusterClient) Members(ctx context.Context) ([]Member, error) {
	cmd := protocol.NewClusterMembers().Command(ctx)
	if err := processOnAnyMember(ctx, cl.client, cmd); err != nil {
		return []Member{}, err
	}

	if err := cmd.Err(); err != nil {
		return []Member{}, processProtocolError(err)
	}

	items, err := cmd.Slice()
	if err != nil {
		return []Member{}, processProtocolError(err)
	}
	var members []Member
	for _, rawItem := range items {
		m := Member{}
		item := rawItem.([]any)
		m.Name = item[0].(string)
		m.Birthdate = item[1].(int64)
		m.Meta = item[3].(string)

		// go-redis/redis package cannot handle uint64 type. At the time of this writing,
		// there is no solution for this, and I don't want to use a soft fork to repair it.
		m.ID = discovery.MemberID(m.Name, m.Birthdate)

		if item[2] == "true" {
			m.Coordinator = true
		}
		members = append(members, m)
	}
	return members, nil
}

// staleAddresses returns the registered addresses that should leave the
// connection pool: everything that is neither reported alive by the cluster
// nor a user-supplied seed. Seeds survive because they may be load balancer
// or DNS names that never appear on the member list yet must stay dialable.
func staleAddresses(registered, alive, seeds map[string]struct{}) []string {
	var stale []string
	for addr := range registered {
		if _, ok := alive[addr]; ok {
			continue
		}
		if _, ok := seeds[addr]; ok {
			continue
		}
		stale = append(stale, addr)
	}
	return stale
}

// evictStaleAddresses reconciles the connection pool with the given set of
// alive member names: it lifts the ban on every alive address and bans every
// stale one, taking dead addresses out of the round-robin rotation used by
// Pick-based commands. Without this, a departed member stays in rotation
// forever and every Nth pick dials it; on a network that drops packets to dead
// peers (a deleted Kubernetes pod, for instance) each such pick burns the full
// dial timeout instead of failing fast. The ban is sticky, so a Get through a
// stale routing table snapshot cannot resurrect a dead address into rotation.
func (cl *ClusterClient) evictStaleAddresses(alive map[string]struct{}) error {
	for addr := range alive {
		// The member is provably alive: lift any earlier ban so the address
		// can rejoin the rotation.
		cl.client.Unban(addr)
	}

	registered := cl.client.Addresses()
	stale := staleAddresses(registered, alive, cl.seeds)

	// Never prune the pool down to nothing. An empty intersection between the
	// member list and the registered addresses means the names the cluster
	// advertises are not the addresses this client dials (NAT or a load
	// balancer in between): evicting everything would brick the client, so
	// keep what we have.
	if len(stale) > 0 && len(stale) == len(registered) {
		cl.logger.V(2).Printf("[WARN] Skipped pruning stale clients: no registered address matches the member list")
		return nil
	}

	for _, addr := range stale {
		// Gone
		if err := cl.client.Ban(addr); err != nil {
			return err
		}
	}
	return nil
}

// pruneStaleClients fetches the list of currently alive members and reconciles
// the connection pool with it. See evictStaleAddresses.
func (cl *ClusterClient) pruneStaleClients(ctx context.Context) error {
	members, err := cl.Members(ctx)
	if err != nil {
		return err
	}

	// Use a map for fast access.
	alive := make(map[string]struct{}, len(members))
	for _, member := range members {
		alive[member.Name] = struct{}{}
	}

	return cl.evictStaleAddresses(alive)
}

// RefreshMetadata fetches a list of available members and the latest routing
// table version. It also closes stale clients, if there are any.
func (cl *ClusterClient) RefreshMetadata(ctx context.Context) error {
	// Clean stale client connections. Members already fails over to the next
	// reachable member, so a refusal here means no member answered.
	if err := cl.pruneStaleClients(ctx); err != nil {
		return err
	}

	// Re-fetch the routing table, we should use the latest routing table version.
	return cl.fetchRoutingTable()
}

// Close stops background routines and frees allocated resources. It is
// idempotent and safe to call concurrently.
//
// Pass a context without a deadline unless the caller genuinely wants a bounded
// teardown: server.Client.Shutdown checks the context between connection pools
// and bails out mid-loop when it expires, leaving an arbitrary subset of the
// pools open with no second chance to reclaim them.
func (cl *ClusterClient) Close(ctx context.Context) error {
	cl.closeOnce.Do(func() {
		cl.cancel()

		// Wait for the background workers:
		// * fetchRoutingTablePeriodically
		cl.wg.Wait()

		// Close the underlying TCP sockets gracefully.
		cl.closeErr = cl.client.Shutdown(ctx)
	})
	return cl.closeErr
}

// NewPubSub returns a new PubSub client with the given options.
func (cl *ClusterClient) NewPubSub(options ...PubSubOption) (*PubSub, error) {
	// No default address: the ClusterClient pool is seeded with all known
	// members at construction, so picking one at random is always possible.
	return newPubSub(cl.client, nil, options...)
}

// NewDMap returns a new DMap client with the given options.
func (cl *ClusterClient) NewDMap(name string, options ...DMapOption) (DMap, error) {
	var dc dmapConfig
	for _, opt := range options {
		opt(&dc)
	}

	if dc.storageEntryImplementation == nil {
		dc.storageEntryImplementation = func() storage.Entry {
			return entry.New()
		}
	}

	return &ClusterDMap{name: name,
		config:        &dc,
		newEntry:      dc.storageEntryImplementation,
		client:        cl.client,
		clusterClient: cl,
	}, nil
}

type ClusterClientOption func(c *clusterClientConfig)

type clusterClientConfig struct {
	logger                    *log.Logger
	logVerbosity              int32
	config                    *config.Client
	hasher                    hasher.Hasher
	routingTableFetchInterval time.Duration
}

// WithHasher sets the hasher the client uses to send each request straight to
// the owner of the key's partition. It should be the hasher the cluster members
// use (config.Config.Hasher). A different hasher still returns correct results,
// since the receiving member hashes the key again and forwards the request to
// the owner, but most requests then take an extra hop. Default hasher is
// github.com/cespare/xxhash/v2, the members' default.
func WithHasher(h hasher.Hasher) ClusterClientOption {
	return func(cfg *clusterClientConfig) {
		cfg.hasher = h
	}
}

func WithLogger(l *log.Logger) ClusterClientOption {
	return func(cfg *clusterClientConfig) {
		cfg.logger = l
	}
}

func WithConfig(c *config.Client) ClusterClientOption {
	return func(cfg *clusterClientConfig) {
		cfg.config = c
	}
}

// withLogVerbosity sets the verbosity level of the logger, mirroring
// config.Config.LogVerbosity. It exists so an embedded member can hand its own
// verbosity to the cluster client it owns, and is deliberately unexported: no
// caller outside this package needs it, and the default already matches
// config.DefaultLogVerbosity.
func withLogVerbosity(verbosity int32) ClusterClientOption {
	return func(cfg *clusterClientConfig) {
		cfg.logVerbosity = verbosity
	}
}

// WithRoutingTableFetchInterval is used to set a custom value to routingTableFetchInterval. ClusterClient implementation
// retrieves the routing table from the cluster to route requests to the partition owners.
func WithRoutingTableFetchInterval(interval time.Duration) ClusterClientOption {
	return func(cfg *clusterClientConfig) {
		cfg.routingTableFetchInterval = interval
	}
}

func (cl *ClusterClient) fetchRoutingTable() error {
	// Derive from the client's context, not from Background: Close cancels it and
	// then waits for the fetcher, so an in-flight fetch has to be interruptible.
	// Otherwise teardown stalls for a full dial/read timeout whenever a tick is
	// in flight against a member that is going away.
	ctx, cancel := context.WithCancel(cl.ctx)
	defer cancel()

	routingTable, err := cl.RoutingTable(ctx)
	if err != nil {
		return fmt.Errorf("error while loading the routing table: %w", err)
	}

	previous := cl.routingTable.Load()
	if previous == nil {
		// First run. Partition count is a constant, actually. It has to be greater than zero.
		cl.partitionCount = uint64(len(routingTable))
	}
	cl.routingTable.Store(routingTable)
	return nil
}

func (cl *ClusterClient) fetchRoutingTablePeriodically() {
	defer cl.wg.Done()

	ticker := time.NewTicker(cl.config.routingTableFetchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-cl.ctx.Done():
			return
		case <-ticker.C:
			err := cl.fetchRoutingTable()
			if err != nil {
				// A failed refresh is retryable and routine during cluster churn or
				// while a member is shutting down: the next tick picks the table up.
				// It is not an error-grade event, so it is gated behind V(2).
				cl.logger.V(2).Printf("[ERROR] Failed to fetch the latest version of the routing table: %s", err)
			}
			// Evict departed members from the round-robin rotation. No retry on
			// failure: a pick that lands on a not-yet-pruned dead address errors
			// out here, advances the rotation past it, and the next tick prunes.
			if err := cl.pruneStaleClients(cl.ctx); err != nil {
				cl.logger.V(2).Printf("[ERROR] Failed to prune stale clients: %s", err)
			}
		}
	}
}

// NewClusterClient creates a new Client instance. It needs one node address at least to discover the whole cluster.
func NewClusterClient(addresses []string, options ...ClusterClientOption) (*ClusterClient, error) {
	if len(addresses) == 0 {
		return nil, fmt.Errorf("addresses cannot be empty")
	}

	var cc clusterClientConfig
	for _, opt := range options {
		opt(&cc)
	}

	if cc.hasher == nil {
		cc.hasher = hasher.NewDefaultHasher()
	}

	if cc.logger == nil {
		cc.logger = log.New(os.Stderr, "logger: ", log.Lshortfile)
	}

	if cc.logVerbosity <= 0 {
		cc.logVerbosity = config.DefaultLogVerbosity
	}

	if cc.config == nil {
		cc.config = config.NewClient()
	}

	if cc.routingTableFetchInterval <= 0 {
		cc.routingTableFetchInterval = DefaultRoutingTableFetchInterval
	}

	if err := cc.config.Sanitize(); err != nil {
		return nil, err
	}
	if err := cc.config.Validate(); err != nil {
		return nil, err
	}

	flogger := flog.New(cc.logger)
	flogger.SetLevel(cc.logVerbosity)

	ctx, cancel := context.WithCancel(context.Background())
	cl := &ClusterClient{
		client: server.NewClient(cc.config),
		config: &cc,
		logger: flogger,
		seeds:  make(map[string]struct{}, len(addresses)),
		ctx:    ctx,
		cancel: cancel,
	}

	// Initialize clients for the given cluster members. The user-supplied
	// addresses are recorded as seeds, which stale-client pruning never
	// removes.
	for _, address := range addresses {
		cl.seeds[address] = struct{}{}
		cl.client.Get(address)
	}

	// The fetcher goroutine is not running yet, so Close here only cancels the
	// context and reclaims the connection pools registered above. Without it a
	// failed construction strands them, and a caller that retries construction
	// accumulates one stranded set per attempt.
	cleanup := func() {
		if err := cl.Close(context.Background()); err != nil {
			cl.logger.V(2).Printf("[ERROR] Failed to close the half-constructed cluster client: %s", err)
		}
	}

	// Discover all cluster members
	members, err := cl.Members(ctx)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("error while discovering the cluster members: %w", err)
	}
	for _, member := range members {
		cl.client.Get(member.Name)
	}

	// Initial fetch. ClusterClient targets the primary owners for a smooth and quick operation.
	if err := cl.fetchRoutingTable(); err != nil {
		cleanup()
		return nil, err
	}

	// Refresh the routing table in every 15 seconds.
	cl.wg.Add(1)
	go cl.fetchRoutingTablePeriodically()

	return cl, nil
}

var (
	_ Client = (*ClusterClient)(nil)
	_ DMap   = (*ClusterDMap)(nil)
)
