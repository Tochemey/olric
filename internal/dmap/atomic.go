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

package dmap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tochemey/olric/internal/discovery"
	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/resp"
	"github.com/tochemey/olric/internal/util"
	"github.com/tochemey/olric/pkg/storage"
)

const (
	// compareAndSwapMinRetryDelay is the first wait before retrying a
	// compare-and-swap that the member taken for the partition owner refused
	// because its routing table names another owner.
	compareAndSwapMinRetryDelay = 25 * time.Millisecond

	// compareAndSwapMaxRetryDelay caps the doubling wait between those retries,
	// so a retry follows soon after the routing tables agree again.
	compareAndSwapMaxRetryDelay = 500 * time.Millisecond
)

func (dm *DMap) loadCurrentAtomicInt(e *env) (int, int64, error) {
	entry, _, err := dm.Get(e.ctx, e.key)
	if errors.Is(err, ErrKeyNotFound) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}

	if entry == nil {
		return 0, 0, nil
	}
	nr, err := util.ParseInt(entry.Value(), 10, 64)
	if err != nil {
		return 0, 0, nil
	}
	return int(nr), entry.TTL(), nil
}

func (dm *DMap) atomicIncrDecr(cmd string, e *env, delta int) (int, error) {
	atomicKey := e.dmap + e.key
	dm.s.locker.Lock(atomicKey)
	defer func() {
		err := dm.s.locker.Unlock(atomicKey)
		if err != nil {
			dm.s.log.V(3).Printf("[ERROR] Failed to release the fine grained lock for key: %s on DMap: %s: %v", e.key, e.dmap, err)
		}
	}()

	current, ttl, err := dm.loadCurrentAtomicInt(e)
	if err != nil {
		return 0, err
	}

	var updated int
	switch cmd {
	case protocol.DMap.Incr:
		updated = current + delta
	case protocol.DMap.Decr:
		updated = current - delta
	default:
		return 0, fmt.Errorf("invalid operation")
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	err = enc.Encode(updated)
	if err != nil {
		return 0, err
	}
	e.value = make([]byte, valueBuf.Len())
	copy(e.value, valueBuf.Bytes())

	if ttl != 0 {
		e.putConfig.HasPX = true
		e.putConfig.PX = time.Until(time.UnixMilli(ttl))
	}
	err = dm.put(e)
	if err != nil {
		return 0, err
	}

	return updated, nil
}

// Incr atomically increments key by delta. The return value is the new value after being incremented or an error.
func (dm *DMap) Incr(ctx context.Context, key string, delta int) (int, error) {
	e := newEnv(ctx)
	e.dmap = dm.name
	e.key = key
	return dm.atomicIncrDecr(protocol.DMap.Incr, e, delta)
}

// Decr atomically decrements key by delta. The return value is the new value after being decremented or an error.
func (dm *DMap) Decr(ctx context.Context, key string, delta int) (int, error) {
	e := newEnv(ctx)
	e.dmap = dm.name
	e.key = key
	return dm.atomicIncrDecr(protocol.DMap.Decr, e, delta)
}

func (dm *DMap) getPut(e *env) (storage.Entry, error) {
	atomicKey := e.dmap + e.key
	dm.s.locker.Lock(atomicKey)
	defer func() {
		err := dm.s.locker.Unlock(atomicKey)
		if err != nil {
			dm.s.log.V(3).Printf("[ERROR] Failed to release the lock for key: %s on DMap: %s: %v", e.key, e.dmap, err)
		}
	}()

	entry, _, err := dm.Get(e.ctx, e.key)
	if errors.Is(err, ErrKeyNotFound) {
		err = nil
	}
	if err != nil {
		return nil, err
	}
	err = dm.put(e)
	if err != nil {
		return nil, err
	}
	if entry == nil {
		// The value is nil.
		return nil, nil
	}
	return entry, nil
}

// GetPut atomically sets key to value and returns the old value stored at key.
func (dm *DMap) GetPut(ctx context.Context, key string, value any) (storage.Entry, error) {
	if value == nil {
		value = struct{}{}
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	err := enc.Encode(value)
	if err != nil {
		return nil, err
	}

	e := newEnv(ctx)
	e.dmap = dm.name
	e.key = key
	e.value = make([]byte, valueBuf.Len())
	copy(e.value, valueBuf.Bytes())

	raw, err := dm.getPut(e)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, nil
	}
	return raw, nil
}

func (dm *DMap) atomicIncrByFloat(e *env, delta float64) (float64, error) {
	atomicKey := e.dmap + e.key
	dm.s.locker.Lock(atomicKey)
	defer func() {
		err := dm.s.locker.Unlock(atomicKey)
		if err != nil {
			dm.s.log.V(3).Printf("[ERROR] Failed to release the fine grained lock for key: %s on DMap: %s: %v", e.key, e.dmap, err)
		}
	}()

	var current float64
	entry, _, err := dm.Get(e.ctx, e.key)
	if errors.Is(err, ErrKeyNotFound) {
		err = nil
	}
	if err != nil {
		return 0, err
	}

	if entry != nil {
		current, err = util.ParseFloat(entry.Value(), 64)
		if err != nil {
			return 0, err
		}
	}

	latest := current + delta
	if err != nil {
		return 0, err
	}

	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	err = enc.Encode(latest)
	if err != nil {
		return 0, err
	}
	e.value = valueBuf.Bytes()
	e.value = make([]byte, valueBuf.Len())
	copy(e.value, valueBuf.Bytes())

	err = dm.put(e)
	if err != nil {
		return 0, err
	}

	return latest, nil
}

// IncrByFloat atomically increments key by delta. The return value is the new value after being incremented or an error.
func (dm *DMap) IncrByFloat(ctx context.Context, key string, delta float64) (float64, error) {
	e := newEnv(ctx)
	e.dmap = dm.name
	e.key = key
	return dm.atomicIncrByFloat(e, delta)
}

// compareAndSwapOnOwner compares and writes e.key on this member, setting
// e.hkey. It returns ErrNotPartitionOwner, without comparing or writing, when
// this member's routing table names another partition owner for the key. It
// holds the key's atomic lock, the one Incr, Decr, GetPut and IncrByFloat
// take, across the read and the write, so no other atomic operation on the
// key runs in between.
// A nil expected requires the key to be absent; any other value requires the
// key to hold exactly those bytes. It reports whether the value was written
// and, on a mismatch, the entry the key holds, nil when the key is absent.
func (x *DMap) compareAndSwapOnOwner(e *env, expected []byte) (bool, storage.Entry, error) {
	atomicKey := e.dmap + e.key
	x.s.locker.Lock(atomicKey)

	defer func() {
		if err := x.s.locker.Unlock(atomicKey); err != nil {
			x.s.log.V(3).Printf("[ERROR] Failed to release the fine grained lock for key: %s on DMap: %s: %v", e.key, e.dmap, err)
		}
	}()

	// Checked under the lock: the owner may change while the call waits
	// behind another one on the key.
	e.hkey = x.s.hkey(e.dmap, e.key)
	if !x.s.primary.PartitionByHKey(e.hkey).Owner().CompareByName(x.s.rt.This()) {
		return false, nil, ErrNotPartitionOwner
	}

	// Read as the owner it just checked it is: Get would hash the key again
	// and, should the owner change meanwhile, read another member's copy
	// under this member's lock.
	current, err := x.getOnCluster(e.ctx, e.hkey, e.key)
	if errors.Is(err, ErrKeyNotFound) {
		current, err = nil, nil
	}

	if err != nil {
		return false, nil, err
	}

	switch {
	case current == nil && expected != nil:
		return false, nil, nil
	case current != nil && (expected == nil || !bytes.Equal(current.Value(), expected)):
		return false, current, nil
	}

	if err := x.put(e); err != nil {
		return false, nil, err
	}

	return true, nil, nil
}

// compareAndSwap runs a compare-and-swap of e.key on the key's partition owner:
// in place when this member owns the key, otherwise by forwarding DM.CAS to the
// owner once, so the atomic lock is always taken on the owner whichever member
// the request reached first. When the owner refuses with ErrNotPartitionOwner,
// which it does only before comparing or writing, it resolves the owner again
// and retries with a growing wait, until the routing tables agree or the time
// remoteCallContext allows runs out. No other error is retried: a call that
// failed otherwise may have written the value. Its results are those of
// compareAndSwapOnOwner.
func (x *DMap) compareAndSwap(e *env, expected []byte) (bool, storage.Entry, error) {
	swapped, current, err := x.compareAndSwapOnOwner(e, expected)
	if !errors.Is(err, ErrNotPartitionOwner) {
		return swapped, current, err
	}

	// Only a call that leaves this member needs the bounded context; the
	// local swap above must not pay for one it never uses.
	ctx, cancel := x.s.remoteCallContext(e.ctx)
	defer cancel()

	retryDelay := compareAndSwapMinRetryDelay

	for {
		owner := x.s.primary.PartitionByHKey(e.hkey).Owner()
		if owner.CompareByName(x.s.rt.This()) {
			swapped, current, err = x.compareAndSwapOnOwner(e, expected)
		} else {
			swapped, current, err = x.forwardCompareAndSwap(ctx, owner, e, expected)
		}

		if !errors.Is(err, ErrNotPartitionOwner) {
			return swapped, current, err
		}

		select {
		case <-ctx.Done():
			return false, nil, err
		case <-time.After(retryDelay):
		}

		retryDelay = min(2*retryDelay, compareAndSwapMaxRetryDelay)
	}
}

// forwardCompareAndSwap sends the compare-and-swap of e to owner, marked as
// forwarded so that owner runs it or refuses it with ErrNotPartitionOwner but
// never forwards it again. Its results are those of compareAndSwapOnOwner on
// owner.
func (x *DMap) forwardCompareAndSwap(ctx context.Context, owner discovery.Member, e *env, expected []byte) (bool, storage.Entry, error) {
	cmd := x.writeCompareAndSwapCommand(e, expected).Command(ctx)
	rc := x.s.client.Get(owner.String())
	if err := rc.Process(ctx, cmd); err != nil {
		return false, nil, protocol.ConvertError(err)
	}

	items, err := cmd.Slice()
	if err != nil {
		return false, nil, protocol.ConvertError(err)
	}

	swapped, raw, err := protocol.ParseCompareAndSwapReply(items)
	if err != nil {
		return false, nil, err
	}

	if raw == nil {
		return swapped, nil, nil
	}

	current := x.engine.NewEntry()
	current.Decode(raw)
	return swapped, current, nil
}

// writeCompareAndSwapCommand builds the DM.CAS command that forwards the
// compare-and-swap of e to the partition owner, marked as forwarded and
// carrying the expiry of e.putConfig.
func (x *DMap) writeCompareAndSwapCommand(e *env, expected []byte) *protocol.CompareAndSwap {
	cmd := protocol.NewCompareAndSwap(e.dmap, e.key, expected, e.value).SetForwarded()
	switch {
	case e.putConfig.HasEX:
		cmd.SetEX(e.putConfig.EX.Seconds())
	case e.putConfig.HasPX:
		cmd.SetPX(e.putConfig.PX.Milliseconds())
	case e.putConfig.HasEXAT:
		cmd.SetEXAT(e.putConfig.EXAT.Seconds())
	case e.putConfig.HasPXAT:
		cmd.SetPXAT(e.putConfig.PXAT.Milliseconds())
	}

	return cmd
}

// CompareAndSwap writes value to key only when the key holds expected, the raw
// value bytes a previous read returned. A nil expected requires the key to be
// absent; a non-nil empty slice requires the key to hold an empty value. The
// comparison and the write run on the key's partition owner under the key's
// atomic lock, wherever the call is made, so concurrent compare-and-swaps of a
// key are serialized across the cluster while the members agree on the owner.
//
// It returns true and a nil entry when the value was written. On a mismatch it
// returns false and the entry the key holds, nil when the key is absent, so a
// caller can retry without another read. Only the expiry options of cfg apply,
// as they do for Put.
func (x *DMap) CompareAndSwap(ctx context.Context, key string, expected []byte, value any, cfg *PutConfig) (bool, storage.Entry, error) {
	valueBuf := pool.Get()
	defer pool.Put(valueBuf)

	enc := resp.New(valueBuf)
	if err := enc.Encode(value); err != nil {
		return false, nil, err
	}

	if cfg == nil {
		cfg = &PutConfig{}
	}

	e := newEnv(ctx)
	e.dmap = x.name
	e.key = key
	e.value = make([]byte, valueBuf.Len())
	copy(e.value, valueBuf.Bytes())

	// NX and XX would contradict the comparison, which already decides whether
	// the key may be written, and the forwarded command cannot carry them.
	e.putConfig = &PutConfig{
		HasEX:   cfg.HasEX,
		EX:      cfg.EX,
		HasPX:   cfg.HasPX,
		PX:      cfg.PX,
		HasEXAT: cfg.HasEXAT,
		EXAT:    cfg.EXAT,
		HasPXAT: cfg.HasPXAT,
		PXAT:    cfg.PXAT,
	}

	return x.compareAndSwap(e, expected)
}
