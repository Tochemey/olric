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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/tochemey/olric/config"
	"github.com/tochemey/olric/hasher"
	"github.com/tochemey/olric/internal/cluster/partitions"
	"github.com/tochemey/olric/internal/dmap"
	"github.com/tochemey/olric/internal/kvstore/entry"
	"github.com/tochemey/olric/internal/protocol"
	"github.com/tochemey/olric/internal/server"
	"github.com/tochemey/olric/internal/testutil"
	"github.com/tochemey/olric/pkg/flog"
	"github.com/tochemey/olric/pkg/storage"
	"github.com/tochemey/olric/stats"
)

func TestClusterClient_Ping(t *testing.T) {
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		cluster.addMember(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		c, err := NewClusterClient([]string{db.name})
		require.NoError(t, err)
		defer func() {
			require.NoError(t, c.Close(ctx))
		}()

		response, err := c.Ping(ctx, db.rt.This().String(), "")
		require.NoError(t, err)
		require.Equal(t, DefaultPingResponse, response)
	})
	t.Run("With TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		config := testutil.NewConfigWithTLS(t, nil, nil)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		c, err := NewClusterClient([]string{db.name}, WithConfig(config.Client))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, c.Close(ctx))
		}()

		response, err := c.Ping(ctx, db.rt.This().String(), "")
		require.NoError(t, err)
		require.Equal(t, DefaultPingResponse, response)
	})
}

func TestClusterClient_Ping_WithMessage(t *testing.T) {
	cluster := newTestCluster(t)
	cluster.addMember(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	message := "Olric is the best!"
	result, err := c.Ping(ctx, db.rt.This().String(), message)
	require.NoError(t, err)
	require.Equal(t, message, result)
}

func TestClusterClient_RoutingTable(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	rt, err := c.RoutingTable(ctx)
	require.NoError(t, err)

	require.Len(t, rt, int(db.config.PartitionCount))
}

func TestClusterClient_RoutingTable_Cluster(t *testing.T) {
	cluster := newTestCluster(t)
	cluster.addMember(t) // Cluster coordinator
	<-time.After(250 * time.Millisecond)

	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	rt, err := c.RoutingTable(ctx)
	require.NoError(t, err)

	require.Len(t, rt, int(db.config.PartitionCount))
}

func TestClusterClient_Put(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)
}

func TestClusterClient_Get(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)

	res, err := gr.String()
	require.NoError(t, err)

	require.Equal(t, res, "myvalue")
}

func TestClusterClient_Delete(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	count, err := dm.Delete(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, 1, count)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Delete_Many_Keys(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	var keys []string
	for i := 0; i < 10; i++ {
		key := testutil.ToKey(i)
		err = dm.Put(context.Background(), key, "myvalue")
		require.NoError(t, err)
		keys = append(keys, key)
	}

	count, err := dm.Delete(context.Background(), keys...)
	require.NoError(t, err)
	require.Equal(t, 10, count)
}

func TestClusterClient_Destroy(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	err = dm.Destroy(ctx)
	require.NoError(t, err)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Incr(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	var errGr errgroup.Group
	for i := 0; i < 10; i++ {
		errGr.Go(func() error {
			_, err := dm.Incr(ctx, "mykey", 1)
			return err
		})
	}

	require.NoError(t, errGr.Wait())

	result, err := dm.Incr(ctx, "mykey", 1)
	require.NoError(t, err)
	require.Equal(t, 11, result)
}

func TestClusterClient_IncrByFloat(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	var errGr errgroup.Group
	for i := 0; i < 10; i++ {
		errGr.Go(func() error {
			_, err := dm.IncrByFloat(ctx, "mykey", 1.2)
			return err
		})
	}

	require.NoError(t, errGr.Wait())

	result, err := dm.IncrByFloat(ctx, "mykey", 1.2)
	require.NoError(t, err)
	require.Equal(t, 13.199999999999998, result)
}

func TestClusterClient_Decr(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", 11)
	require.NoError(t, err)

	var errGr errgroup.Group
	for i := 0; i < 10; i++ {
		errGr.Go(func() error {
			_, err := dm.Decr(ctx, "mykey", 1)
			return err
		})
	}

	require.NoError(t, errGr.Wait())

	result, err := dm.Decr(ctx, "mykey", 1)
	require.NoError(t, err)
	require.Equal(t, 0, result)
}

func TestClusterClient_GetPut(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	gr, err := dm.GetPut(ctx, "mykey", "myvalue")
	require.NoError(t, err)
	require.Nil(t, gr)

	gr, err = dm.GetPut(ctx, "mykey", "myvalue-2")
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "myvalue", value)
}

func TestClusterClient_CompareAndSwap(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", []byte("absent"), "v1")
	require.NoError(t, err)
	require.False(t, swapped)
	require.Nil(t, current)

	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", nil, "v1", EX(time.Hour))
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.NotZero(t, gr.TTL())

	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", nil, "v2")
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)

	value, err := current.String()
	require.NoError(t, err)
	require.Equal(t, "v1", value)

	swapped, _, err = dm.CompareAndSwap(ctx, "mykey", gr.RawValue(), "v2")
	require.NoError(t, err)
	require.True(t, swapped)

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)

	value, err = gr.String()
	require.NoError(t, err)
	require.Equal(t, "v2", value)

	_, _, err = dm.CompareAndSwap(ctx, "mykey", nil, struct{}{})
	require.Error(t, err)
}

func TestClusterClient_CompareAndSwap_EmptyValue(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)
	require.NoError(t, dm.Put(ctx, "mykey", ""))

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)

	// The empty raw value travels as an empty EXPECTED argument, which the
	// member must compare rather than read as a request for an absent key.
	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", gr.RawValue(), "v1")
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)
	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "v1", value)
}

func TestProcessProtocolError_NotPartitionOwner(t *testing.T) {
	// The member registers the wire prefix of the dmap errors.
	cluster := newTestCluster(t)
	cluster.addMember(t)

	err := processProtocolError(errors.New("NOTPARTITIONOWNER not the partition owner"))
	require.ErrorIs(t, err, ErrNotPartitionOwner)
}

func TestClusterDMap_writeCompareAndSwapCommand(t *testing.T) {
	testCases := map[string]struct {
		option   PutOption
		expected *protocol.CompareAndSwap
	}{
		"EX":   {option: EX(10 * time.Second), expected: &protocol.CompareAndSwap{EX: 10}},
		"PX":   {option: PX(100 * time.Millisecond), expected: &protocol.CompareAndSwap{PX: 100}},
		"EXAT": {option: EXAT(1700000000 * time.Second), expected: &protocol.CompareAndSwap{EXAT: 1700000000}},
		"PXAT": {option: PXAT(1700000000000 * time.Millisecond), expected: &protocol.CompareAndSwap{PXAT: 1700000000000}},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var pc dmap.PutConfig
			tc.option(&pc)

			tc.expected.DMap = "mydmap"
			tc.expected.Key = "mykey"
			tc.expected.Expected = []byte("old")
			tc.expected.Value = []byte("new")
			dm := &ClusterDMap{name: "mydmap"}
			require.Equal(t, tc.expected, dm.writeCompareAndSwapCommand(&pc, "mykey", []byte("old"), []byte("new")))
		})
	}
}

func TestClusterClient_Expire(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	err = dm.Expire(ctx, "mykey", time.Millisecond)
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Lock_Unlock(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	lx, err := dm.Lock(ctx, "lock.foo.key", time.Second)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.NoError(t, err)
}

func TestClusterClient_Lock_Lease(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	lx, err := dm.Lock(ctx, "lock.foo.key", time.Second)
	require.NoError(t, err)

	err = lx.Lease(ctx, time.Millisecond)
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	err = lx.Unlock(ctx)
	require.ErrorIs(t, err, ErrNoSuchLock)
}

func TestClusterClient_Lock_ErrLockNotAcquired(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	_, err = dm.Lock(ctx, "lock.foo.key", time.Second)
	require.NoError(t, err)

	_, err = dm.Lock(ctx, "lock.foo.key", time.Millisecond)
	require.ErrorIs(t, err, ErrLockNotAcquired)
}

func TestClusterClient_LockWithTimeout(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	lx, err := dm.LockWithTimeout(ctx, "lock.foo.key", time.Hour, time.Second)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.NoError(t, err)
}

func TestClusterClient_LockWithTimeout_ErrNoSuchLock(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	lx, err := dm.LockWithTimeout(ctx, "lock.foo.key", time.Millisecond, time.Second)
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	err = lx.Unlock(ctx)
	require.ErrorIs(t, err, ErrNoSuchLock)
}

func TestClusterClient_LockWithTimeout_Then_Lease(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	lx, err := dm.LockWithTimeout(ctx, "lock.foo.key", 50*time.Millisecond, time.Second)
	require.NoError(t, err)

	// Expand its timeout value
	err = lx.Lease(ctx, time.Hour)
	require.NoError(t, err)

	<-time.After(100 * time.Millisecond)

	_, err = dm.Lock(ctx, "lock.foo.key", time.Millisecond)
	require.ErrorIs(t, err, ErrLockNotAcquired)
}

func TestClusterClient_LockWithTimeout_ErrLockNotAcquired(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	_, err = dm.LockWithTimeout(ctx, "lock.foo.key", time.Hour, time.Second)
	require.NoError(t, err)

	_, err = dm.Lock(ctx, "lock.foo.key", time.Millisecond)
	require.Equal(t, err, ErrLockNotAcquired)
}

func TestClusterClient_Put_Ex(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue", EX(time.Second))
	require.NoError(t, err)

	<-time.After(time.Second)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Put_PX(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue", PX(time.Millisecond))
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Put_EXAT(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue", EXAT(time.Duration(time.Now().Add(time.Second).UnixNano())))
	require.NoError(t, err)

	<-time.After(time.Second)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Put_PXAT(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue", PXAT(time.Duration(time.Now().Add(time.Millisecond).UnixNano())))
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Put_NX(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue-2", NX())
	require.ErrorIs(t, err, ErrKeyFound)

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "myvalue", value)
}

func TestClusterClient_Put_XX(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue-2", XX())
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestClusterClient_Stats(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	var empty stats.Stats
	s, err := c.Stats(ctx, db.rt.This().String())
	require.NoError(t, err)
	require.Nil(t, s.Runtime)
	require.NotEqual(t, empty, s)
}

func TestClusterClient_Stats_Cluster(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)
	db2 := cluster.addMember(t)

	<-time.After(250 * time.Millisecond)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	var empty stats.Stats
	s, err := c.Stats(ctx, db2.rt.This().String())
	require.NoError(t, err)
	require.Nil(t, s.Runtime)
	require.NotEqual(t, empty, s)
	require.Equal(t, db2.rt.This().String(), s.Member.String())
}

func TestClusterClient_Stats_CollectRuntime(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	var empty stats.Stats
	s, err := c.Stats(ctx, db.rt.This().String(), CollectRuntime())
	require.NoError(t, err)
	require.NotNil(t, s.Runtime)
	require.NotEqual(t, empty, s)
}

func TestClusterClient_Set_Options(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()

	lg := log.New(os.Stderr, "logger: ", log.Lshortfile)
	cfg := config.NewClient()
	c, err := NewClusterClient([]string{db.name}, WithConfig(cfg), WithLogger(lg))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	require.Equal(t, cfg, c.config.config)
	require.Equal(t, lg, c.config.logger)
}

func TestClusterClient_Members(t *testing.T) {
	cluster := newTestCluster(t)
	cluster.addMember(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	members, err := c.Members(ctx)
	require.NoError(t, err)
	require.Len(t, members, 2)

	coordinator := db.rt.Discovery().GetCoordinator()
	for _, member := range members {
		require.NotEqual(t, "", member.Name)
		require.NotEqual(t, 0, member.ID)
		require.NotEqual(t, 0, member.Birthdate)
		if coordinator.ID == member.ID {
			require.True(t, member.Coordinator)
		} else {
			require.False(t, member.Coordinator)
		}
	}
}

func TestClusterClient_smartPick(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)
	db3 := cluster.addMember(t)
	db4 := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient(
		[]string{db1.name, db2.name, db3.name, db4.name},
		WithHasher(hasher.NewDefaultHasher()),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	var expectedOwners map[string]struct{}
	err = testutil.TryWithInterval(20, 100*time.Millisecond, func() error {
		if err := c.fetchRoutingTable(); err != nil {
			return err
		}

		raw := c.routingTable.Load()
		if raw == nil {
			return fmt.Errorf("routing table is empty")
		}

		routingTable, ok := raw.(RoutingTable)
		if !ok {
			return fmt.Errorf("routing table is corrupt")
		}

		owners := make(map[string]struct{})
		for _, route := range routingTable {
			if len(route.PrimaryOwners) == 0 {
				continue
			}
			primary := route.PrimaryOwners[len(route.PrimaryOwners)-1]
			owners[primary] = struct{}{}
		}

		if len(owners) == 0 {
			return fmt.Errorf("routing table has no owners")
		}
		expectedOwners = owners
		return nil
	})
	require.NoError(t, err)
	expectedOwnerCount := len(expectedOwners)

	clients := make(map[string]struct{})
	for i := 0; i < 1000; i++ {
		rc, err := c.smartPick("mydmap", testutil.ToKey(i))
		require.NoError(t, err)
		clients[rc.String()] = struct{}{}
	}
	require.Len(t, clients, expectedOwnerCount)
}

func TestWithRoutingTableFetchInterval_Option(t *testing.T) {
	cfg := &clusterClientConfig{}
	opt := WithRoutingTableFetchInterval(3 * time.Second)
	opt(cfg)

	require.Equal(t, 3*time.Second, cfg.routingTableFetchInterval)
}

// getDeadAddr returns an address on the loopback interface that refuses
// connections: it binds an ephemeral port and closes the listener right away.
func getDeadAddr(t *testing.T) string {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// newFastFailClientConfig returns a sanitized client configuration without
// retries, so commands sent to dead nodes fail immediately.
func newFastFailClientConfig(t *testing.T) *config.Client {
	t.Helper()

	cc := &config.Client{
		MaxRetries:  -1,
		DialTimeout: time.Second,
	}
	require.NoError(t, cc.Sanitize())
	require.NoError(t, cc.Validate())
	return cc
}

// newStaticRoutingTable builds a routing table where every partition is owned
// by the given address.
func newStaticRoutingTable(partitionCount uint64, owner string) RoutingTable {
	rt := RoutingTable{}
	for partID := uint64(0); partID < partitionCount; partID++ {
		rt[partID] = Route{PrimaryOwners: []string{owner}}
	}
	return rt
}

// newDeadClusterClient returns a ClusterClient and a ClusterDMap that are wired
// to a TCP endpoint that refuses connections.
func newDeadClusterClient(t *testing.T) (*ClusterClient, *ClusterDMap, string) {
	t.Helper()

	deadAddr := getDeadAddr(t)
	c := server.NewClient(newFastFailClientConfig(t))
	// Register the dead address, Pick will always return it.
	c.Get(deadAddr)

	cl := &ClusterClient{
		client:         c,
		config:         &clusterClientConfig{routingTableFetchInterval: time.Minute, hasher: hasher.NewDefaultHasher()},
		logger:         newTestFlogger(&bytes.Buffer{}),
		partitionCount: 7,
	}
	cl.ctx, cl.cancel = context.WithCancel(context.Background())
	cl.routingTable.Store(newStaticRoutingTable(cl.partitionCount, deadAddr))

	dm := &ClusterDMap{
		name:          "mydmap",
		newEntry:      func() storage.Entry { return entry.New() },
		config:        &dmapConfig{},
		client:        c,
		clusterClient: cl,
	}
	return cl, dm, deadAddr
}

func TestClusterClient_clientByPartID_Errors(t *testing.T) {
	t.Run("routing table is empty", func(t *testing.T) {
		cl := &ClusterClient{}
		_, err := cl.clientByPartID(0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "routing table is empty")
	})

	t.Run("routing table is corrupt", func(t *testing.T) {
		cl := &ClusterClient{}
		cl.routingTable.Store("this-is-not-a-routing-table")
		_, err := cl.clientByPartID(0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "routing table is corrupt")
	})

	t.Run("empty primary owners", func(t *testing.T) {
		cl := &ClusterClient{client: server.NewClient(newFastFailClientConfig(t))}
		cl.routingTable.Store(RoutingTable{})
		_, err := cl.clientByPartID(0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "primary owners list for 0 is empty")
	})
}

func TestClusterDMap_smartPick_Error_Propagation(t *testing.T) {
	// A ClusterClient without a routing table makes smartPick fail for all
	// DMap operations that route requests to partition owners.
	cl := &ClusterClient{config: &clusterClientConfig{hasher: hasher.NewDefaultHasher()}, partitionCount: 7}
	dm := &ClusterDMap{
		name:          "mydmap",
		newEntry:      func() storage.Entry { return entry.New() },
		config:        &dmapConfig{},
		client:        server.NewClient(newFastFailClientConfig(t)),
		clusterClient: cl,
	}

	ctx := context.Background()

	err := dm.Put(ctx, "mykey", "myvalue")
	require.Error(t, err)
	require.Contains(t, err.Error(), "routing table is empty")

	_, err = dm.Get(ctx, "mykey")
	require.Error(t, err)

	_, err = dm.Incr(ctx, "mykey", 1)
	require.Error(t, err)

	_, err = dm.Decr(ctx, "mykey", 1)
	require.Error(t, err)

	_, err = dm.GetPut(ctx, "mykey", "myvalue")
	require.Error(t, err)

	_, err = dm.IncrByFloat(ctx, "mykey", 1.2)
	require.Error(t, err)

	err = dm.Expire(ctx, "mykey", time.Second)
	require.Error(t, err)

	_, err = dm.Lock(ctx, "mykey", time.Second)
	require.Error(t, err)

	_, err = dm.LockWithTimeout(ctx, "mykey", time.Second, time.Second)
	require.Error(t, err)

	lctx := &ClusterLockContext{key: "mykey", token: "token", dm: dm}
	err = lctx.Unlock(ctx)
	require.Error(t, err)

	err = lctx.Lease(ctx, time.Second)
	require.Error(t, err)
}

func TestClusterDMap_Encode_Errors(t *testing.T) {
	// smartPick succeeds (clients are created lazily, no connection is made)
	// but encoding an unsupported value type fails.
	c := server.NewClient(newFastFailClientConfig(t))
	cl := &ClusterClient{client: c, config: &clusterClientConfig{hasher: hasher.NewDefaultHasher()}, partitionCount: 7}
	cl.routingTable.Store(newStaticRoutingTable(cl.partitionCount, "127.0.0.1:0"))
	dm := &ClusterDMap{
		name:          "mydmap",
		newEntry:      func() storage.Entry { return entry.New() },
		config:        &dmapConfig{},
		client:        c,
		clusterClient: cl,
	}

	type unsupported struct{ A int }
	ctx := context.Background()

	err := dm.Put(ctx, "mykey", unsupported{A: 1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "can't marshal")

	_, err = dm.GetPut(ctx, "mykey", unsupported{A: 1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "can't marshal")
}

// Regression test for https://github.com/Tochemey/olric/issues/53. smartPick
// must route a key to the owner of the partition the client's own hasher
// selects, whichever hasher another instance in the process uses.
func TestClusterClient_smartPick_UsesConfiguredHasher(t *testing.T) {
	const partitionCount = 7

	c := server.NewClient(newFastFailClientConfig(t))
	cl := &ClusterClient{client: c, config: &clusterClientConfig{hasher: fnvHasher{}}, partitionCount: partitionCount}
	rt := RoutingTable{}
	for partID := uint64(0); partID < partitionCount; partID++ {
		rt[partID] = Route{PrimaryOwners: []string{fmt.Sprintf("127.0.0.1:%d", 20000+partID)}}
	}
	cl.routingTable.Store(rt)

	key := keyWithDistinctPartitions(t, "mydmap", partitionCount)
	rc, err := cl.smartPick("mydmap", key)
	require.NoError(t, err)

	partID := partitions.HKey(fnvHasher{}, "mydmap", key) % partitionCount
	require.Equal(t, fmt.Sprintf("127.0.0.1:%d", 20000+partID), rc.Options().Addr)
}

func TestClusterClient_DeadNode_Errors(t *testing.T) {
	cl, dm, deadAddr := newDeadClusterClient(t)
	ctx := context.Background()

	err := dm.Put(ctx, "mykey", "myvalue")
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Get(ctx, "mykey")
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Delete(ctx, "mykey")
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Incr(ctx, "mykey", 1)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Decr(ctx, "mykey", 1)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.GetPut(ctx, "mykey", "myvalue")
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.IncrByFloat(ctx, "mykey", 1.2)
	require.ErrorIs(t, err, ErrConnRefused)

	err = dm.Expire(ctx, "mykey", time.Second)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Lock(ctx, "mykey", time.Second)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.LockWithTimeout(ctx, "mykey", time.Second, time.Second)
	require.ErrorIs(t, err, ErrConnRefused)

	lctx := &ClusterLockContext{key: "mykey", token: "token", dm: dm}
	err = lctx.Unlock(ctx)
	require.ErrorIs(t, err, ErrConnRefused)

	err = lctx.Lease(ctx, time.Second)
	require.ErrorIs(t, err, ErrConnRefused)

	err = dm.Destroy(ctx)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = dm.Scan(ctx)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = cl.Ping(ctx, deadAddr, "hello")
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = cl.RoutingTable(ctx)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = cl.Stats(ctx, deadAddr)
	require.ErrorIs(t, err, ErrConnRefused)

	_, err = cl.Members(ctx)
	require.ErrorIs(t, err, ErrConnRefused)
}

func TestClusterClient_Pick_Errors(t *testing.T) {
	// A server.Client without registered addresses makes Pick fail.
	c := server.NewClient(newFastFailClientConfig(t))
	cl := &ClusterClient{client: c, partitionCount: 7}
	// fetchRoutingTable derives its context from the client's, which
	// NewClusterClient would have set.
	cl.ctx, cl.cancel = context.WithCancel(context.Background())
	t.Cleanup(cl.cancel)

	dm := &ClusterDMap{
		name:          "mydmap",
		newEntry:      func() storage.Entry { return entry.New() },
		config:        &dmapConfig{},
		client:        c,
		clusterClient: cl,
	}

	ctx := context.Background()

	_, err := dm.Delete(ctx, "mykey")
	require.Error(t, err)
	require.Contains(t, err.Error(), "no available client")

	err = dm.Destroy(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no available client")

	_, err = cl.RoutingTable(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no available client")

	_, err = cl.Members(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no available client")

	err = cl.RefreshMetadata(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no available client")

	err = cl.fetchRoutingTable()
	require.Error(t, err)
	require.Contains(t, err.Error(), "error while loading the routing table")
}

func TestClusterDMap_makeGetResponse_Error(t *testing.T) {
	dm := &ClusterDMap{
		name:     "mydmap",
		newEntry: func() storage.Entry { return entry.New() },
	}

	cmd := redis.NewStringCmd(context.Background())
	cmd.SetErr(errors.New("something went wrong"))

	_, err := dm.makeGetResponse(cmd)
	require.Error(t, err)
}

func TestClusterClient_Close_Twice(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)

	require.NoError(t, c.Close(ctx))
	// The second call is a no-op: the context is already canceled.
	require.NoError(t, c.Close(ctx))
}

func TestClusterClient_NewDMap_WithOptions(t *testing.T) {
	cl := &ClusterClient{client: server.NewClient(newFastFailClientConfig(t))}
	dm, err := cl.NewDMap("mydmap", StorageEntryImplementation(func() storage.Entry {
		return entry.New()
	}))
	require.NoError(t, err)
	require.Equal(t, "mydmap", dm.Name())
}

// newTestFlogger returns a logger verbose enough to emit the V(2) messages the
// tests assert on.
func newTestFlogger(w io.Writer) *flog.Logger {
	l := flog.New(log.New(w, "", 0))
	l.SetLevel(config.DefaultLogVerbosity)
	return l
}

// safeBuffer is a goroutine-safe bytes.Buffer used to capture log output.
type safeBuffer struct {
	mtx sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) String() string {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.buf.String()
}

func TestClusterClient_fetchRoutingTablePeriodically_Error(t *testing.T) {
	buf := &safeBuffer{}
	cl := &ClusterClient{
		// No registered addresses: fetching the routing table always fails.
		client: server.NewClient(newFastFailClientConfig(t)),
		config: &clusterClientConfig{routingTableFetchInterval: time.Millisecond},
		logger: newTestFlogger(buf),
	}
	cl.ctx, cl.cancel = context.WithCancel(context.Background())

	cl.wg.Add(1)
	go cl.fetchRoutingTablePeriodically()

	err := testutil.TryWithInterval(50, 10*time.Millisecond, func() error {
		if !strings.Contains(buf.String(), "[ERROR] Failed to fetch the latest version of the routing table") {
			return errors.New("no fetch error logged yet")
		}
		// The prune that follows the fetch fails for the same reason and must
		// be logged, not silently dropped.
		if !strings.Contains(buf.String(), "[ERROR] Failed to prune stale clients") {
			return errors.New("no prune error logged yet")
		}
		return nil
	})
	require.NoError(t, err)

	cl.cancel()
	cl.wg.Wait()
}

func TestNewClusterClient_Errors(t *testing.T) {
	t.Run("empty addresses", func(t *testing.T) {
		_, err := NewClusterClient([]string{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "addresses cannot be empty")
	})

	t.Run("member discovery fails", func(t *testing.T) {
		deadAddr := getDeadAddr(t)
		_, err := NewClusterClient([]string{deadAddr}, WithConfig(newFastFailClientConfig(t)))
		require.Error(t, err)
		require.Contains(t, err.Error(), "error while discovering the cluster members")
	})
}

// A standalone ClusterClient gets no memberlist events, so the periodic
// routing table fetcher is its only chance to notice a departed member.
// Without pruning there, the dead address stays in the round-robin rotation
// forever and every Nth pick of a Pick-based command dials it; on a
// packet-dropping network each such pick burns the full dial timeout. The
// invariant asserted here is rotation membership, which is
// environment-independent.
func TestClusterClient_fetchRoutingTablePeriodically_PrunesDeadMembers(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db1.name}, WithRoutingTableFetchInterval(100*time.Millisecond))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	// The cluster client discovers every member at construction time.
	db2Addr := db2.rt.This().String()
	require.Contains(t, c.client.Addresses(), db2Addr)

	require.NoError(t, db2.Shutdown(ctx))

	// The next successful prune tick evicts the departed address. A tick whose
	// Members call lands on the dead address fails fast, advances the rotation
	// and leaves the eviction to the following tick.
	require.Eventually(t, func() bool {
		_, ok := c.client.Addresses()[db2Addr]
		return !ok
	}, 10*time.Second, 100*time.Millisecond)

	// The surviving member must stay in the rotation.
	require.Contains(t, c.client.Addresses(), db1.rt.This().String())
}

func TestClusterClient_staleAddresses(t *testing.T) {
	set := func(items ...string) map[string]struct{} {
		m := make(map[string]struct{}, len(items))
		for _, item := range items {
			m[item] = struct{}{}
		}
		return m
	}

	// Alive addresses and seeds survive; everything else is stale.
	stale := staleAddresses(
		set("alive:3320", "seed:3320", "dead:3320"),
		set("alive:3320"),
		set("seed:3320"),
	)
	require.Equal(t, []string{"dead:3320"}, stale)

	// Nothing alive, no seeds: everything is stale. The caller's empty-pool
	// guard is responsible for refusing this wholesale eviction.
	stale = staleAddresses(set("a:3320", "b:3320"), set(), set())
	require.Len(t, stale, 2)

	// Nil seed set (a manually constructed client) must not panic.
	stale = staleAddresses(set("a:3320"), set("a:3320"), nil)
	require.Empty(t, stale)
}

// The prune must never empty the pool: an empty intersection between the
// advertised member names and the registered addresses means the client dials
// through NAT or a load balancer, and evicting everything would brick it.
func TestClusterClient_evictStaleAddresses_NeverPrunesToEmpty(t *testing.T) {
	cl := &ClusterClient{
		client: server.NewClient(newFastFailClientConfig(t)),
		logger: newTestFlogger(&safeBuffer{}),
	}
	cl.client.Get("127.0.0.1:3320")
	cl.client.Get("127.0.0.1:3321")

	// No advertised name matches a registered address: keep what we have.
	require.NoError(t, cl.evictStaleAddresses(map[string]struct{}{"10.0.0.1:3320": {}}))
	require.Len(t, cl.client.Addresses(), 2)

	// One registered address is alive: the other one is genuinely stale and
	// the guard must not block its eviction.
	require.NoError(t, cl.evictStaleAddresses(map[string]struct{}{"127.0.0.1:3320": {}}))
	addresses := cl.client.Addresses()
	require.Len(t, addresses, 1)
	require.Contains(t, addresses, "127.0.0.1:3320")
}

// User-supplied seed addresses must survive pruning even when the cluster does
// not list them as members: a seed may be a load balancer or DNS name. The
// non-seed dead member in the same run proves the prune actually executed.
func TestClusterClient_pruneStaleClients_NeverPrunesSeeds(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)
	db3 := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db1.name}, WithRoutingTableFetchInterval(100*time.Millisecond))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	db1Addr := db1.rt.This().String()
	db3Addr := db3.rt.This().String()
	require.Contains(t, c.client.Addresses(), db1Addr)
	require.Contains(t, c.client.Addresses(), db3Addr)

	// Kill the seed member and a non-seed member.
	require.NoError(t, db1.Shutdown(ctx))
	require.NoError(t, db3.Shutdown(ctx))

	// The non-seed dead member disappears: the prune ran.
	require.Eventually(t, func() bool {
		_, ok := c.client.Addresses()[db3Addr]
		return !ok
	}, 10*time.Second, 100*time.Millisecond)

	// The dead seed is exempt, and the surviving member stays.
	require.Contains(t, c.client.Addresses(), db1Addr)
	require.Contains(t, c.client.Addresses(), db2.rt.This().String())
}

// evictStaleAddresses lifts the ban on addresses the member list reports
// alive, so a member that comes back is dialed again by Pick-based commands
// even if its address was registered while the ban was in effect.
func TestClusterClient_evictStaleAddresses_UnbansAliveMembers(t *testing.T) {
	cl := &ClusterClient{
		client: server.NewClient(newFastFailClientConfig(t)),
		logger: newTestFlogger(&safeBuffer{}),
	}

	// Addresses chosen so neither is a substring of the other.
	returning := "10.255.255.255:3320"
	surviving := "127.0.0.1:3320"
	cl.client.Get(surviving)
	require.NoError(t, cl.client.Ban(returning))
	require.NotNil(t, cl.client.Get(returning))

	// Banned: out of the rotation.
	for i := 0; i < 10; i++ {
		rc, err := cl.client.Pick()
		require.NoError(t, err)
		require.NotContains(t, rc.String(), returning)
	}

	alive := map[string]struct{}{returning: {}, surviving: {}}
	require.NoError(t, cl.evictStaleAddresses(alive))

	// Alive again: back in the rotation.
	seen := false
	for i := 0; i < 10; i++ {
		rc, err := cl.client.Pick()
		require.NoError(t, err)
		if strings.Contains(rc.String(), returning) {
			seen = true
			break
		}
	}
	require.True(t, seen, "an alive address must rejoin the rotation")
}

// RefreshMetadata still prunes dead members when called explicitly, now
// through the same seed-aware eviction as the periodic prune.
func TestClusterClient_RefreshMetadata_PrunesDeadMembers(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)

	ctx := context.Background()
	// A long fetch interval keeps the background prune out of the picture:
	// only the explicit RefreshMetadata calls below may evict the dead member.
	c, err := NewClusterClient([]string{db1.name}, WithRoutingTableFetchInterval(time.Hour))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	db2Addr := db2.rt.This().String()
	require.Contains(t, c.client.Addresses(), db2Addr)

	require.NoError(t, db2.Shutdown(ctx))

	// Retry until the leave has propagated to db1's member list.
	require.Eventually(t, func() bool {
		if err := c.RefreshMetadata(ctx); err != nil {
			return false
		}
		_, ok := c.client.Addresses()[db2Addr]
		return !ok
	}, 10*time.Second, 100*time.Millisecond)
}

// A departed member stays in a standalone ClusterClient's rotation until the
// next routing table tick prunes it. Commands that any member can answer must
// skip it and be answered by a live member instead of failing.
func TestClusterClient_AnyMemberCommands_SkipUnreachableMember(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	// A long fetch interval keeps the background prune from removing the
	// unreachable address during the test; the fast-fail configuration keeps
	// each refused dial from being retried.
	c, err := NewClusterClient([]string{db.name}, WithRoutingTableFetchInterval(time.Hour), WithConfig(newFastFailClientConfig(t)))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	c.client.Get(getDeadAddr(t))
	require.Len(t, c.client.Addresses(), 2)

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	// The rotation alternates between the two addresses, so one of two
	// consecutive calls of each command lands on the unreachable one first.
	for range 2 {
		_, err = c.RoutingTable(ctx)
		require.NoError(t, err)
	}

	for range 2 {
		_, err = c.Members(ctx)
		require.NoError(t, err)
	}

	for range 2 {
		_, err = dm.Delete(ctx, "mykey")
		require.NoError(t, err)
	}

	for range 2 {
		require.NoError(t, dm.Destroy(ctx))
	}

	for range 2 {
		require.NoError(t, c.RefreshMetadata(ctx))
	}
}

// A departing member's pool can be closed while a command still holds it, and
// the command then fails with redis.ErrClosed without being sent. Commands that
// any member can answer must skip such a pool like an unreachable member.
func TestClusterClient_AnyMemberCommands_SkipClosedPool(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c := server.NewClient(newFastFailClientConfig(t))
	c.Get(db.name)
	// Close the pool but keep it in the rotation, as during the race above.
	closedAddr := getDeadAddr(t)
	require.NoError(t, c.Get(closedAddr).Close())
	defer func() {
		require.NoError(t, c.Close(db.name))
	}()

	cl := &ClusterClient{client: c, config: &clusterClientConfig{hasher: hasher.NewDefaultHasher()}, logger: newTestFlogger(&bytes.Buffer{})}
	dm := &ClusterDMap{
		name:          "mydmap",
		newEntry:      func() storage.Entry { return entry.New() },
		config:        &dmapConfig{},
		client:        c,
		clusterClient: cl,
	}

	// The rotation alternates between the two addresses, so one of two
	// consecutive calls of each command lands on the closed pool first.
	for range 2 {
		_, err := cl.RoutingTable(ctx)
		require.NoError(t, err)
	}

	for range 2 {
		_, err := cl.Members(ctx)
		require.NoError(t, err)
	}

	for range 2 {
		_, err := dm.Delete(ctx, "mykey")
		require.NoError(t, err)
	}

	for range 2 {
		require.NoError(t, dm.Destroy(ctx))
	}
}

// RefreshMetadata must return when no member is reachable instead of retrying
// the refused member list forever.
func TestClusterClient_RefreshMetadata_NoReachableMember(t *testing.T) {
	cl, _, _ := newDeadClusterClient(t)
	defer cl.cancel()

	done := make(chan error, 1)
	go func() {
		done <- cl.RefreshMetadata(context.Background())
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrConnRefused)
	case <-time.After(10 * time.Second):
		t.Fatal("RefreshMetadata did not return although no member is reachable")
	}
}
