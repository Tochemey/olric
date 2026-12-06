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
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
	"golang.org/x/sync/errgroup"

	"github.com/tochemey/olric/internal/discovery"
	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/resp"
	"github.com/tochemey/olric/internal/testcluster"
	"github.com/tochemey/olric/internal/testutil"
)

func TestDMap_loadCurrentAtomicInt(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	key := "incr"

	ttlDuration := time.Second * 5
	s.config.DMaps.TTLDuration = time.Second * 5

	dm, err := s.NewDMap("atomic_test")
	require.NoError(t, err)

	_, err = dm.Incr(ctx, key, 1)
	if err != nil {
		s.log.V(2).Printf("[ERROR] Failed to call Incr: %v", err)
		return
	}

	e := newEnv(ctx)
	e.dmap = dm.name
	e.key = key
	_, ttl, err := dm.loadCurrentAtomicInt(e)
	require.NoError(t, err)

	<-time.After(time.Millisecond * 500)
	require.WithinDuration(t, time.UnixMilli(ttl), time.Now(), ttlDuration)
}

func TestDMap_Atomic_Incr(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var wg sync.WaitGroup
	var start chan struct{}
	key := "incr"

	ctx := context.Background()
	incr := func(dm *DMap) {
		<-start
		defer wg.Done()

		_, err := dm.Incr(ctx, key, 1)
		if err != nil {
			s.log.V(2).Printf("[ERROR] Failed to call Incr: %v", err)
			return
		}
	}

	dm, err := s.NewDMap("atomic_test")
	require.NoError(t, err)

	start = make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go incr(dm)
	}
	close(start)
	wg.Wait()

	gr, _, err := dm.Get(ctx, key)
	require.NoError(t, err)

	var res int
	err = resp.Scan(gr.Value(), &res)
	require.NoError(t, err)
	require.Equal(t, 100, res)
}

func TestDMap_Atomic_Decr(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var wg sync.WaitGroup
	var start chan struct{}
	key := "decr"

	ctx := context.Background()

	decr := func(dm *DMap) {
		<-start
		defer wg.Done()

		_, err := dm.Decr(ctx, key, 1)
		if err != nil {
			s.log.V(2).Printf("[ERROR] Failed to call Decr: %v", err)
			return
		}
	}

	dm, err := s.NewDMap("atomic_test")
	require.NoError(t, err)

	start = make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go decr(dm)
	}
	close(start)
	wg.Wait()

	res, _, err := dm.Get(context.Background(), key)
	require.NoError(t, err)

	var value int
	err = resp.Scan(res.Value(), &value)
	require.NoError(t, err)
	require.Equal(t, -100, value)
}

func TestDMap_Atomic_GetPut(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var total int64
	var wg sync.WaitGroup
	var start chan struct{}
	key := "getput"
	getput := func(dm *DMap, i int) {
		<-start
		defer wg.Done()

		gr, err := dm.GetPut(context.Background(), key, i)
		if err != nil {
			s.log.V(2).Printf("[ERROR] Failed to call Decr: %v", err)
			return
		}
		if gr != nil {
			var oldval int
			err = resp.Scan(gr.Value(), &oldval)
			require.NoError(t, err)
			atomic.AddInt64(&total, int64(oldval))
		}
	}

	dm, err := s.NewDMap("atomic_test")
	require.NoError(t, err)

	start = make(chan struct{})
	var final int64
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go getput(dm, i)
		final += int64(i)
	}
	close(start)
	wg.Wait()

	gr, _, err := dm.Get(context.Background(), key)
	require.NoError(t, err)

	var last int
	err = resp.Scan(gr.Value(), &last)
	require.NoError(t, err)

	atomic.AddInt64(&total, int64(last))
	require.Equal(t, final, atomic.LoadInt64(&total))
}

func TestDMap_Atomic_IncrByFloat(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var wg sync.WaitGroup
	var start chan struct{}
	key := "incrbyfloat"

	ctx := context.Background()
	incrByFloat := func(dm *DMap) {
		<-start
		defer wg.Done()

		_, err := dm.IncrByFloat(ctx, key, 1.2)
		if err != nil {
			s.log.V(2).Printf("[ERROR] Failed to call IncrByFloat: %v", err)
			return
		}
	}

	dm, err := s.NewDMap("atomic_test")
	require.NoError(t, err)

	start = make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go incrByFloat(dm)
	}
	close(start)
	wg.Wait()

	gr, _, err := dm.Get(ctx, key)
	require.NoError(t, err)

	var res float64
	err = resp.Scan(gr.Value(), &res)
	require.NoError(t, err)
	require.Equal(t, 120.0000000000002, res)
}

func TestDMap_incrCommandHandler(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			cmd := protocol.NewIncr("mydmap", "mykey", 1).Command(context.Background())
			rc := s.client.Get(s.rt.This().String())
			err := rc.Process(context.Background(), cmd)
			if err != nil {
				return err
			}
			_, err = cmd.Result()
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	cmd := protocol.NewGet("mydmap", "mykey").Command(context.Background())
	rc := s.client.Get(s.rt.This().String())
	err := rc.Process(context.Background(), cmd)
	require.NoError(t, err)

	value, err := cmd.Bytes()
	require.NoError(t, err)
	v := new(int)
	err = resp.Scan(value, v)
	require.NoError(t, err)
	require.Equal(t, 100, *v)
}

func TestDMap_incrCommandHandler_Single_Request(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	cmd := protocol.NewIncr("mydmap", "mykey", 100).Command(context.Background())
	rc := s.client.Get(s.rt.This().String())
	err := rc.Process(context.Background(), cmd)
	require.NoError(t, err)
	value, err := cmd.Result()

	require.NoError(t, err)
	require.Equal(t, 100, int(value))
}

func TestDMap_decrCommandHandler(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			cmd := protocol.NewDecr("mydmap", "mykey", 1).Command(context.Background())
			rc := s.client.Get(s.rt.This().String())
			err := rc.Process(context.Background(), cmd)
			if err != nil {
				return err
			}
			_, err = cmd.Result()
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	cmd := protocol.NewGet("mydmap", "mykey").Command(context.Background())
	rc := s.client.Get(s.rt.This().String())
	err := rc.Process(context.Background(), cmd)
	require.NoError(t, err)

	value, err := cmd.Bytes()
	require.NoError(t, err)
	v := new(int)
	err = resp.Scan(value, v)
	require.NoError(t, err)
	require.Equal(t, -100, *v)
}

func TestDMap_decrCommandHandler_Single_Request(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	cmd := protocol.NewDecr("mydmap", "mykey", 100).Command(context.Background())
	rc := s.client.Get(s.rt.This().String())
	err := rc.Process(context.Background(), cmd)
	require.NoError(t, err)
	value, err := cmd.Result()

	require.NoError(t, err)
	require.Equal(t, -100, int(value))
}

func TestDMap_exGetPutOperation(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var total int64
	var final int64
	start := make(chan struct{})

	getPut := func(i int) error {
		<-start

		buf := bytes.NewBuffer(nil)
		enc := resp.New(buf)
		err := enc.Encode(i)
		if err != nil {
			return err
		}

		cmd := protocol.NewGetPut("mydmap", "mykey", buf.Bytes()).Command(context.Background())
		rc := s.client.Get(s.rt.This().String())
		err = rc.Process(context.Background(), cmd)
		if err == redis.Nil {
			return nil
		}
		if err != nil {
			return err
		}
		val, err := cmd.Bytes()
		if err != nil {
			return err
		}

		if len(val) != 0 {
			oldval := new(int)
			err = resp.Scan(val, oldval)
			if err != nil {
				return err
			}
			atomic.AddInt64(&total, int64(*oldval))
		}
		return nil
	}

	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		num := i
		errGr.Go(func() error {
			return getPut(num)
		})
		final += int64(i)
	}

	close(start)
	require.NoError(t, errGr.Wait())

	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	gr, _, err := dm.Get(context.Background(), "mykey")
	require.NoError(t, err)

	var last int
	err = resp.Scan(gr.Value(), &last)
	require.NoError(t, err)

	atomic.AddInt64(&total, int64(last))
	require.Equal(t, final, atomic.LoadInt64(&total))
}

func TestDMap_incrByFloatCommandHandler(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			cmd := protocol.NewIncrByFloat("mydmap", "mykey", 1.2).Command(context.Background())
			rc := s.client.Get(s.rt.This().String())
			err := rc.Process(context.Background(), cmd)
			if err != nil {
				return err
			}
			_, err = cmd.Result()
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	cmd := protocol.NewGet("mydmap", "mykey").Command(context.Background())
	rc := s.client.Get(s.rt.This().String())
	err := rc.Process(context.Background(), cmd)
	require.NoError(t, err)

	value, err := cmd.Bytes()
	require.NoError(t, err)
	v := new(float64)
	err = resp.Scan(value, v)
	require.NoError(t, err)
	require.Equal(t, 120.0000000000002, *v)
}

func encodeVal(t *testing.T, v any) []byte {
	t.Helper()
	buf := bytes.NewBuffer(nil)
	require.NoError(t, resp.New(buf).Encode(v))
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out
}

func TestDMap_Incr_NonNumericValue(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// Store a value that cannot be parsed as an integer. loadCurrentAtomicInt
	// should treat it as zero and the increment should still succeed.
	err = dm.Put(ctx, "counter", "not-a-number", nil)
	require.NoError(t, err)

	latest, err := dm.Incr(ctx, "counter", 5)
	require.NoError(t, err)
	require.Equal(t, 5, latest)
}

func TestDMap_IncrByFloat_ParseError(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// Store a value that cannot be parsed as a float. IncrByFloat must fail.
	err = dm.Put(ctx, "fcounter", "not-a-float", nil)
	require.NoError(t, err)

	_, err = dm.IncrByFloat(ctx, "fcounter", 1.5)
	require.Error(t, err)
}

func TestDMap_GetPut_NilValue(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// A nil value exercises the value==nil branch which substitutes an empty
	// struct. That value is not encodable, so GetPut returns an error.
	_, err = dm.GetPut(ctx, "k", nil)
	require.Error(t, err)

	// First GetPut on a missing key returns a nil old entry.
	old, err := dm.GetPut(ctx, "k2", "first")
	require.NoError(t, err)
	require.Nil(t, old)

	// Second GetPut returns the previously stored entry.
	old, err = dm.GetPut(ctx, "k2", "second")
	require.NoError(t, err)
	require.NotNil(t, old)
}

func TestDMap_incrByFloatCommandHandler_ParseError(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "fkey", "not-a-float", nil)
	require.NoError(t, err)

	cmd := protocol.NewIncrByFloat("mydmap", "fkey", 1.2).Command(s.ctx)
	rc := s.client.Get(s.rt.This().String())
	err = rc.Process(s.ctx, cmd)
	if err == nil {
		err = cmd.Err()
	}
	require.Error(t, err)
}

func TestDMap_getPutCommandHandler_RawAndNull(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())

	// First GetPut: no previous value, the handler writes a null reply.
	cmd := protocol.NewGetPut("mydmap", "mykey", encodeVal(t, 1)).Command(s.ctx)
	err := rc.Process(s.ctx, cmd)
	require.ErrorIs(t, err, redis.Nil)

	// Second GetPut with Raw set: handler returns the previous entry encoded.
	cmd = protocol.NewGetPut("mydmap", "mykey", encodeVal(t, 2)).SetRaw().Command(s.ctx)
	err = rc.Process(s.ctx, cmd)
	require.NoError(t, err)
	value, err := cmd.Bytes()
	require.NoError(t, err)
	require.NotEmpty(t, value)
}

func TestDMap_incrCommandHandler_WriteQuorumError(t *testing.T) {
	cluster := testcluster.New(NewService)
	c := testutil.NewConfig()
	c.ReplicaCount = 2
	c.WriteQuorum = 2
	e := testcluster.NewEnvironment(c)
	s := cluster.AddMember(e).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())
	cmd := protocol.NewIncr("mydmap", "counter", 1).Command(s.ctx)
	err := rc.Process(s.ctx, cmd)
	if err == nil {
		err = cmd.Err()
	}
	require.Error(t, err)
}

func TestDMap_decrCommandHandler_WriteQuorumError(t *testing.T) {
	cluster := testcluster.New(NewService)
	c := testutil.NewConfig()
	c.ReplicaCount = 2
	c.WriteQuorum = 2
	e := testcluster.NewEnvironment(c)
	s := cluster.AddMember(e).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())
	cmd := protocol.NewDecr("mydmap", "counter", 1).Command(s.ctx)
	err := rc.Process(s.ctx, cmd)
	if err == nil {
		err = cmd.Err()
	}
	require.Error(t, err)
}

func TestDMap_getPutCommandHandler_WriteQuorumError(t *testing.T) {
	cluster := testcluster.New(NewService)
	c := testutil.NewConfig()
	c.ReplicaCount = 2
	c.WriteQuorum = 2
	e := testcluster.NewEnvironment(c)
	s := cluster.AddMember(e).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())
	cmd := protocol.NewGetPut("mydmap", "mykey", encodeVal(t, 1)).Command(s.ctx)
	err := rc.Process(s.ctx, cmd)
	if err == nil {
		err = cmd.Err()
	}
	require.Error(t, err)
}

// keyOwnedBy returns a key of dmap whose partition owner, as s sees it, is owner.
func keyOwnedBy(t *testing.T, s *Service, dmap string, owner discovery.Member) string {
	t.Helper()

	for i := 0; i < 10000; i++ {
		key := testutil.ToKey(i)
		if s.primary.PartitionByHKey(s.hkey(dmap, key)).Owner().CompareByName(owner) {
			return key
		}
	}

	t.Fatalf("no key of %s is owned by %s", dmap, owner)
	return ""
}

func TestDMap_CompareAndSwap_Insert(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", nil, 42, nil)
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	entry, _, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, 42), entry.Value())

	// The key exists now, so a nil expected no longer matches and the stored
	// entry is handed back.
	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", nil, 99, nil)
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)
	require.Equal(t, encodeVal(t, 42), current.Value())
}

func TestDMap_CompareAndSwap_Update(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)
	require.NoError(t, dm.Put(ctx, "mykey", 1, nil))

	entry, _, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", entry.Value(), 2, nil)
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	entry, _, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, 2), entry.Value())
}

func TestDMap_CompareAndSwap_Mismatch(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)
	require.NoError(t, dm.Put(ctx, "mykey", "v1", nil))

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", encodeVal(t, "stale"), "v2", nil)
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)
	require.Equal(t, encodeVal(t, "v1"), current.Value())

	entry, _, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
}

func TestDMap_CompareAndSwap_ExpectedButAbsent(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", encodeVal(t, "v1"), "v2", nil)
	require.NoError(t, err)
	require.False(t, swapped)
	require.Nil(t, current)

	_, _, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestDMap_CompareAndSwap_EmptyValue(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// An empty string is stored with zero value bytes.
	require.NoError(t, dm.Put(ctx, "mykey", "", nil))

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", nil, "v1", nil)
	require.NoError(t, err)
	require.False(t, swapped, "a nil expected requires the key to be absent")
	require.NotNil(t, current)
	require.Empty(t, current.Value())

	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", []byte{}, "v1", nil)
	require.NoError(t, err)
	require.True(t, swapped, "an empty expected matches an empty value")
	require.Nil(t, current)

	entry, _, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
}

func TestDMap_CompareAndSwap_TTL(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	cfg := &PutConfig{HasPX: true, PX: 50 * time.Millisecond}
	swapped, _, err := dm.CompareAndSwap(ctx, "mykey", nil, "ephemeral", cfg)
	require.NoError(t, err)
	require.True(t, swapped)

	_, _, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, _, err := dm.Get(ctx, "mykey")
		return errors.Is(err, ErrKeyNotFound)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestDMap_CompareAndSwap_IgnoresNXAndXX(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// XX alone would refuse to write the absent key.
	swapped, _, err := dm.CompareAndSwap(ctx, "mykey", nil, "v1", &PutConfig{HasXX: true})
	require.NoError(t, err)
	require.True(t, swapped)

	// NX alone would refuse to overwrite the existing key.
	swapped, _, err = dm.CompareAndSwap(ctx, "mykey", encodeVal(t, "v1"), "v2", &PutConfig{HasNX: true})
	require.NoError(t, err)
	require.True(t, swapped)

	entry, _, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v2"), entry.Value())
}

func TestDMap_CompareAndSwap_EncodeError(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	_, _, err = dm.CompareAndSwap(context.Background(), "mykey", nil, struct{}{}, nil)
	require.Error(t, err)
}

func TestDMap_CompareAndSwap_Concurrent(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)
	require.NoError(t, dm.Put(ctx, "counter", 0, nil))

	const goroutines = 16
	const increments = 20

	var errGr errgroup.Group
	for i := 0; i < goroutines; i++ {
		errGr.Go(func() error {
			for j := 0; j < increments; j++ {
				for {
					entry, _, err := dm.Get(ctx, "counter")
					if err != nil {
						return err
					}

					var counter int
					if err := resp.Scan(entry.Value(), &counter); err != nil {
						return err
					}

					swapped, _, err := dm.CompareAndSwap(ctx, "counter", entry.Value(), counter+1, nil)
					if err != nil {
						return err
					}

					if swapped {
						break
					}
				}
			}

			return nil
		})
	}

	require.NoError(t, errGr.Wait())

	entry, _, err := dm.Get(ctx, "counter")
	require.NoError(t, err)

	var counter int
	require.NoError(t, resp.Scan(entry.Value(), &counter))
	require.Equal(t, goroutines*increments, counter)
}

// TestDMap_CompareAndSwap_EmptyValueForwarded guards that an empty expected
// value stays a comparison across the wire: the owner receives an empty
// EXPECTED argument and must match it against a key set to an empty value,
// not take it for a request that the key be absent.
func TestDMap_CompareAndSwap_EmptyValueForwarded(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm1, err := s1.NewDMap("mydmap")
	require.NoError(t, err)
	dm2, err := s2.NewDMap("mydmap")
	require.NoError(t, err)

	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())
	require.NoError(t, dm1.Put(ctx, key, "", nil))

	swapped, current, err := dm1.CompareAndSwap(ctx, key, nil, "v1", nil)
	require.NoError(t, err)
	require.False(t, swapped, "a key set to an empty value is not absent")
	require.NotNil(t, current)

	swapped, current, err = dm1.CompareAndSwap(ctx, key, []byte{}, "v1", nil)
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	entry, _, err := dm2.Get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
}

func TestDMap_CompareAndSwap_ForwardedToOwner(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm1, err := s1.NewDMap("mydmap")
	require.NoError(t, err)
	dm2, err := s2.NewDMap("mydmap")
	require.NoError(t, err)

	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())

	swapped, current, err := dm1.CompareAndSwap(ctx, key, encodeVal(t, "v0"), "v1", nil)
	require.NoError(t, err)
	require.False(t, swapped)
	require.Nil(t, current)

	swapped, current, err = dm1.CompareAndSwap(ctx, key, nil, "v1", &PutConfig{HasEX: true, EX: time.Hour})
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	entry, _, err := dm2.Get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
	require.NotZero(t, entry.TTL())

	// A mismatch answered by the owner carries the entry it holds.
	swapped, current, err = dm1.CompareAndSwap(ctx, key, encodeVal(t, "stale"), "v2", nil)
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)
	require.Equal(t, encodeVal(t, "v1"), current.Value())
}

func TestDMap_writeCompareAndSwapCommand(t *testing.T) {
	testCases := map[string]struct {
		cfg      *PutConfig
		expected *protocol.CompareAndSwap
	}{
		"EX": {
			cfg:      &PutConfig{HasEX: true, EX: 10 * time.Second},
			expected: &protocol.CompareAndSwap{EX: 10},
		},
		"PX": {
			cfg:      &PutConfig{HasPX: true, PX: 100 * time.Millisecond},
			expected: &protocol.CompareAndSwap{PX: 100},
		},
		"EXAT": {
			cfg:      &PutConfig{HasEXAT: true, EXAT: 1700000000 * time.Second},
			expected: &protocol.CompareAndSwap{EXAT: 1700000000},
		},
		"PXAT": {
			cfg:      &PutConfig{HasPXAT: true, PXAT: 1700000000000 * time.Millisecond},
			expected: &protocol.CompareAndSwap{PXAT: 1700000000000},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			e := newEnv(context.Background())
			e.dmap = "mydmap"
			e.key = "mykey"
			e.value = []byte("new")
			e.putConfig = tc.cfg

			tc.expected.DMap = "mydmap"
			tc.expected.Key = "mykey"
			tc.expected.Expected = []byte("old")
			tc.expected.Value = []byte("new")
			tc.expected.Forwarded = true
			require.Equal(t, tc.expected, (&DMap{}).writeCompareAndSwapCommand(e, []byte("old")))
		})
	}
}

func TestDMap_compareAndSwapCommandHandler(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	rc := s.client.Get(s.rt.This().String())

	cmd := protocol.NewCompareAndSwap("mydmap", "mykey", nil, encodeVal(t, "v1")).Command(s.ctx)
	require.NoError(t, rc.Process(s.ctx, cmd))
	items, err := cmd.Slice()
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), nil}, items)

	cmd = protocol.NewCompareAndSwap("mydmap", "mykey", encodeVal(t, "stale"), encodeVal(t, "v2")).Command(s.ctx)
	require.NoError(t, rc.Process(s.ctx, cmd))
	items, err = cmd.Slice()
	require.NoError(t, err)

	swapped, raw, err := protocol.ParseCompareAndSwapReply(items)
	require.NoError(t, err)
	require.False(t, swapped)

	current := dm.engine.NewEntry()
	current.Decode(raw)
	require.Equal(t, encodeVal(t, "v1"), current.Value())
}

func TestDMap_compareAndSwapCommandHandler_TTL(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	ctx := context.Background()
	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	rc := s.client.Get(s.rt.This().String())
	expireAt := time.Now().Add(time.Hour)
	testCases := map[string]func(*protocol.CompareAndSwap){
		"EX":   func(c *protocol.CompareAndSwap) { c.SetEX(time.Hour.Seconds()) },
		"PX":   func(c *protocol.CompareAndSwap) { c.SetPX(time.Hour.Milliseconds()) },
		"EXAT": func(c *protocol.CompareAndSwap) { c.SetEXAT(float64(expireAt.Unix())) },
		"PXAT": func(c *protocol.CompareAndSwap) { c.SetPXAT(expireAt.UnixMilli()) },
	}

	for name, setTTL := range testCases {
		t.Run(name, func(t *testing.T) {
			casCmd := protocol.NewCompareAndSwap("mydmap", name, nil, encodeVal(t, "v1"))
			setTTL(casCmd)

			cmd := casCmd.Command(s.ctx)
			require.NoError(t, rc.Process(s.ctx, cmd))

			entry, _, err := dm.Get(ctx, name)
			require.NoError(t, err)
			require.NotZero(t, entry.TTL())
		})
	}
}

func TestDMap_compareAndSwapCommandHandler_ForwardedToOwner(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm2, err := s2.NewDMap("mydmap")
	require.NoError(t, err)

	// The command reaches s1, which does not own the key, as it does from a
	// client hashing keys with another hasher.
	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())
	rc := s1.client.Get(s1.rt.This().String())
	cmd := protocol.NewCompareAndSwap("mydmap", key, nil, encodeVal(t, "v1")).Command(s1.ctx)
	require.NoError(t, rc.Process(s1.ctx, cmd))
	items, err := cmd.Slice()
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), nil}, items)

	entry, _, err := dm2.Get(context.Background(), key)
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
}

func TestDMap_compareAndSwapCommandHandler_ForwardedToNonOwner(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm2, err := s2.NewDMap("mydmap")
	require.NoError(t, err)

	// A forwarded command that reaches a member which does not own the key is
	// refused, not forwarded again, and nothing is written.
	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())
	rc := s1.client.Get(s1.rt.This().String())
	cmd := protocol.NewCompareAndSwap("mydmap", key, nil, encodeVal(t, "v1")).SetForwarded().Command(s1.ctx)
	err = rc.Process(s1.ctx, cmd)
	require.ErrorIs(t, protocol.ConvertError(err), ErrNotPartitionOwner)

	_, _, err = dm2.Get(context.Background(), key)
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestDMap_CompareAndSwap_OwnersDisagree(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm1, err := s1.NewDMap("mydmap")
	require.NoError(t, err)

	// s1 takes s2 for the owner while s2 takes s1, as members can while a new
	// routing table spreads. Without the single-forward rule the command would
	// pass between them until the caller gave up.
	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())
	hkey := s1.hkey("mydmap", key)
	s2.primary.PartitionByHKey(hkey).SetOwners([]discovery.Member{s1.rt.This()})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, _, err = dm1.CompareAndSwap(ctx, key, nil, "v1", nil)
	require.ErrorIs(t, err, ErrNotPartitionOwner)
	require.Less(t, time.Since(start), 2*time.Second)

	s2.primary.PartitionByHKey(hkey).SetOwners([]discovery.Member{s2.rt.This()})
	_, _, err = dm1.Get(context.Background(), key)
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestDMap_CompareAndSwap_OwnersConverge(t *testing.T) {
	cluster := testcluster.New(NewService)
	s1 := cluster.AddMember(nil).(*Service)
	s2 := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm1, err := s1.NewDMap("mydmap")
	require.NoError(t, err)

	key := keyOwnedBy(t, s1, "mydmap", s2.rt.This())
	hkey := s1.hkey("mydmap", key)
	s2.primary.PartitionByHKey(hkey).SetOwners([]discovery.Member{s1.rt.This()})

	// s2 installs the agreed table while s1 is retrying.
	go func() {
		time.Sleep(150 * time.Millisecond)
		s2.primary.PartitionByHKey(hkey).SetOwners([]discovery.Member{s2.rt.This()})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	swapped, current, err := dm1.CompareAndSwap(ctx, key, nil, "v1", nil)
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	entry, _, err := dm1.Get(context.Background(), key)
	require.NoError(t, err)
	require.Equal(t, encodeVal(t, "v1"), entry.Value())
}

func TestDMap_CompareAndSwap_ForwardErrorNotRetried(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	// A failed forward may have written the value, so only a refusal from a
	// member that is not the owner is retried; this one fails at once.
	hkey := s.hkey("mydmap", "mykey")
	s.primary.PartitionByHKey(hkey).SetOwners([]discovery.Member{newUnreachableMember(t)})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	_, _, err = dm.CompareAndSwap(ctx, "mykey", nil, "v1", nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotPartitionOwner)
	require.Less(t, time.Since(start), 5*time.Second)
}

// slowCompareAndSwapOwner serves the connection handshake and counts the
// DM.CAS commands that reach it without ever answering one, like an owner
// whose write outlasts the caller's read timeout. It returns the member it
// stands for and the count.
func slowCompareAndSwapOwner(t *testing.T) (discovery.Member, *atomic.Int64) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	received := new(atomic.Int64)
	go func() {
		_ = redcon.Serve(ln,
			func(conn redcon.Conn, cmd redcon.Command) {
				if strings.EqualFold(string(cmd.Args[0]), protocol.DMap.CompareAndSwap) {
					received.Add(1)
					return
				}

				conn.WriteError("ERR unknown command")
			},
			func(redcon.Conn) bool { return true },
			func(redcon.Conn, error) {},
		)
	}()

	t.Cleanup(func() {
		_ = ln.Close()
	})

	name := ln.Addr().String()
	member := discovery.Member{
		Name:      name,
		NameHash:  xxhash.Sum64([]byte(name)),
		ID:        discovery.MemberID(name, 1),
		Birthdate: 1,
	}

	return member, received
}

// TestDMap_CompareAndSwap_ForwardNotResent guards that a forwarded DM.CAS
// whose reply does not arrive within the read timeout is not sent again: the
// owner may have applied it, and a resend would compare against the value it
// wrote.
func TestDMap_CompareAndSwap_ForwardNotResent(t *testing.T) {
	c := testutil.NewConfig()
	c.Client.ReadTimeout = 200 * time.Millisecond
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(testcluster.NewEnvironment(c)).(*Service)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("mydmap")
	require.NoError(t, err)

	owner, received := slowCompareAndSwapOwner(t)
	s.primary.PartitionByHKey(s.hkey("mydmap", "mykey")).SetOwners([]discovery.Member{owner})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, _, err = dm.CompareAndSwap(ctx, "mykey", nil, "v1", nil)
	require.Error(t, err)
	require.Equal(t, int64(1), received.Load(), "a DM.CAS that may have been applied must not be sent again")
}

func TestDMap_compareAndSwapCommandHandler_ParseError(t *testing.T) {
	cluster := testcluster.New(NewService)
	s := cluster.AddMember(nil).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())
	cmd := redis.NewCmd(s.ctx, protocol.DMap.CompareAndSwap, "mydmap", "mykey")
	err := rc.Process(s.ctx, cmd)
	require.Error(t, err)
}

func TestDMap_compareAndSwapCommandHandler_WriteQuorumError(t *testing.T) {
	cluster := testcluster.New(NewService)
	c := testutil.NewConfig()
	c.ReplicaCount = 2
	c.WriteQuorum = 2
	e := testcluster.NewEnvironment(c)
	s := cluster.AddMember(e).(*Service)
	defer cluster.Shutdown()

	rc := s.client.Get(s.rt.This().String())
	cmd := protocol.NewCompareAndSwap("mydmap", "mykey", nil, encodeVal(t, 1)).Command(s.ctx)
	err := rc.Process(s.ctx, cmd)
	require.Error(t, err)
}

// swapValues returns the two values a compare-and-swap benchmark alternates a
// key between. A []byte value is stored as is, so each one is also the
// expected value of the swap that replaces it.
func swapValues() [2][]byte {
	return [2][]byte{[]byte("value-a"), []byte("value-b")}
}

func BenchmarkDMap_CompareAndSwap_ReplicaCount1(b *testing.B) {
	cluster, s := newBenchmarkCluster(b, 1, 1)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("bench")
	require.NoError(b, err)
	keys := benchmarkKeys(b, s, "bench", 1024, false)
	values := swapValues()
	ctx := context.Background()
	for _, key := range keys {
		require.NoError(b, dm.Put(ctx, key, values[0], nil))
	}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		turn := (i / len(keys)) % 2
		swapped, _, err := dm.CompareAndSwap(ctx, keys[i%len(keys)], values[turn], values[1-turn], nil)
		if err != nil || !swapped {
			b.Fatalf("swapped: %v, err: %v", swapped, err)
		}
	}
}

func BenchmarkDMap_CompareAndSwap_Mismatch(b *testing.B) {
	cluster, s := newBenchmarkCluster(b, 1, 1)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("bench")
	require.NoError(b, err)
	keys := benchmarkKeys(b, s, "bench", 1024, false)
	values := swapValues()
	ctx := context.Background()
	for _, key := range keys {
		require.NoError(b, dm.Put(ctx, key, values[0], nil))
	}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		swapped, current, err := dm.CompareAndSwap(ctx, keys[i%len(keys)], values[1], values[1], nil)
		if err != nil || swapped || current == nil {
			b.Fatalf("swapped: %v, current: %v, err: %v", swapped, current, err)
		}
	}
}

func BenchmarkDMap_CompareAndSwap_Parallel(b *testing.B) {
	cluster, s := newBenchmarkCluster(b, 1, 1)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("bench")
	require.NoError(b, err)
	keys := benchmarkKeys(b, s, "bench", 4096, false)
	values := swapValues()
	ctx := context.Background()
	for _, key := range keys {
		require.NoError(b, dm.Put(ctx, key, values[0], nil))
	}

	// Each goroutine swaps its own keys, so every swap matches.
	var workers atomic.Int64
	const perWorker = 64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		offset := int(workers.Add(1)-1) * perWorker % len(keys)
		own := keys[offset : offset+perWorker]
		for i := 0; pb.Next(); i++ {
			turn := (i / perWorker) % 2
			swapped, _, err := dm.CompareAndSwap(ctx, own[i%perWorker], values[turn], values[1-turn], nil)
			if err != nil || !swapped {
				b.Errorf("swapped: %v, err: %v", swapped, err)
				return
			}
		}
	})
}

func BenchmarkDMap_CompareAndSwap_Forwarded(b *testing.B) {
	cluster, s := newBenchmarkCluster(b, 2, 1)
	defer cluster.Shutdown()

	dm, err := s.NewDMap("bench")
	require.NoError(b, err)

	var keys []string
	for i := 0; len(keys) < 1024; i++ {
		key := testutil.ToKey(i)
		if !s.primary.PartitionByHKey(s.hkey("bench", key)).Owner().CompareByName(s.rt.This()) {
			keys = append(keys, key)
		}
	}

	values := swapValues()
	ctx := context.Background()
	for _, key := range keys {
		require.NoError(b, dm.Put(ctx, key, values[0], nil))
	}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		turn := (i / len(keys)) % 2
		swapped, _, err := dm.CompareAndSwap(ctx, keys[i%len(keys)], values[turn], values[1-turn], nil)
		if err != nil || !swapped {
			b.Fatalf("swapped: %v, err: %v", swapped, err)
		}
	}
}
