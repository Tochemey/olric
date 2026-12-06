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
	"fmt"
	"hash/fnv"
	"strings"
	"testing"
	"time"

	"github.com/kapetan-io/tackle/autotls"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/tochemey/olric/config"
	"github.com/tochemey/olric/hasher"
	"github.com/tochemey/olric/internal/cluster/partitions"
	"github.com/tochemey/olric/internal/dmap"
	"github.com/tochemey/olric/internal/kvstore/entry"
	"github.com/tochemey/olric/internal/testutil"
	"github.com/tochemey/olric/pkg/storage"
)

func TestEmbeddedClient_NewDMap(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	_, err := e.NewDMap("mydmap")
	require.NoError(t, err)
}

func TestEmbeddedClient_DMap_Put(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(context.Background(), "mykey", "myvalue")
		require.NoError(t, err)
	})

	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(context.Background(), "mykey", "myvalue")
		require.NoError(t, err)
	})
}

func TestEmbeddedClient_DMap_Put_EX(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", EX(time.Second))
		require.NoError(t, err)

		<-time.After(time.Second)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", EX(time.Second))
		require.NoError(t, err)

		<-time.After(time.Second)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
}

func TestEmbeddedClient_DMap_Put_PX(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", PX(time.Millisecond))
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", PX(time.Millisecond))
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
}

func TestEmbeddedClient_DMap_Put_EXAT(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", EXAT(time.Duration(time.Now().Add(time.Second).UnixNano())))
		require.NoError(t, err)

		<-time.After(time.Second)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", EXAT(time.Duration(time.Now().Add(time.Second).UnixNano())))
		require.NoError(t, err)

		<-time.After(time.Second)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
}

func TestEmbeddedClient_DMap_Put_PXAT(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", PXAT(time.Duration(time.Now().Add(time.Millisecond).UnixNano())))
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", PXAT(time.Duration(time.Now().Add(time.Millisecond).UnixNano())))
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
}

func TestEmbeddedClient_DMap_Put_NX(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", NX())
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.NoError(t, err)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		ctx := context.Background()
		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		err = dm.Put(ctx, "mykey", "myvalue", NX())
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		_, err = dm.Get(ctx, "mykey")
		require.NoError(t, err)
	})
}

func TestEmbeddedClient_DMap_Put_XX(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(ctx, "mykey", "myvalue", XX())
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestEmbeddedClient_DMap_Get(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(context.Background(), "mykey", "myvalue")
	require.NoError(t, err)

	gr, err := dm.Get(context.Background(), "mykey")
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "myvalue", value)
}

func TestEmbeddedClient_DMap_Delete(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm.Put(context.Background(), "mykey", "myvalue")
	require.NoError(t, err)

	count, err := dm.Delete(context.Background(), "mykey")
	require.NoError(t, err)
	require.Equal(t, 1, count)

	_, err = dm.Get(context.Background(), "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestEmbeddedClient_DMap_Delete_Many_Keys(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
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

func TestEmbeddedClient_DMap_Atomic_Incr(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			_, err := dm.Incr(ctx, "mykey", 1)
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	gr, err := dm.Get(context.Background(), "mykey")
	res, err := gr.Int()
	require.NoError(t, err)
	require.Equal(t, 100, res)
}

func TestEmbeddedClient_DMap_Atomic_Decr(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	err = dm.Put(ctx, "mykey", 100)
	require.NoError(t, err)

	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			_, err := dm.Decr(ctx, "mykey", 1)
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	gr, err := dm.Get(context.Background(), "mykey")
	res, err := gr.Int()
	require.NoError(t, err)
	require.Equal(t, 0, res)
}

func TestEmbeddedClient_DMap_GetPut(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	gr, err := dm.GetPut(context.Background(), "mykey", "myvalue")
	require.NoError(t, err)

	_, err = gr.String()
	require.ErrorIs(t, err, ErrNilResponse)

	gr, err = dm.GetPut(context.Background(), "mykey", "myvalue-2")
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "myvalue", value)
}

func TestEmbeddedClient_DMap_Atomic_IncrByFloat(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	var errGr errgroup.Group
	for i := 0; i < 100; i++ {
		errGr.Go(func() error {
			_, err := dm.IncrByFloat(ctx, "mykey", 1.2)
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	gr, err := dm.Get(context.Background(), "mykey")
	res, err := gr.Float64()
	require.NoError(t, err)
	require.Equal(t, 120.0000000000002, res)
}

func TestEmbeddedClient_DMap_Expire(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	err = dm.Put(ctx, "mykey", "myvalue")
	require.NoError(t, err)

	err = dm.Expire(ctx, "mykey", time.Millisecond)
	require.NoError(t, err)

	<-time.After(2 * time.Millisecond)

	_, err = dm.Get(context.Background(), "mykey")
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestEmbeddedClient_DMap_Destroy(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	for i := 0; i < 100; i++ {
		err = dm.Put(ctx, fmt.Sprintf("mykey-%d", i), "myvalue")
		require.NoError(t, err)
	}

	err = dm.Destroy(ctx)
	require.NoError(t, err)

	// Destroy is an async command. Wait for some time to see its effect.
	<-time.After(100 * time.Millisecond)

	stats, err := e.Stats(ctx, e.db.rt.This().String())
	require.NoError(t, err)
	var total int
	for _, part := range stats.Partitions {
		total += part.Length
	}
	require.Greater(t, 100, total)
}

func TestEmbeddedClient_DMap_Lock(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := "lock.key.test"

	lx, err := dm.Lock(ctx, key, time.Second)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.NoError(t, err)
}

func TestEmbeddedClient_DMap_Lock_ErrLockNotAcquired(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := "lock.key.test"

	_, err = dm.Lock(ctx, key, time.Second)
	require.NoError(t, err)

	_, err = dm.Lock(ctx, key, time.Millisecond)
	require.ErrorIs(t, err, ErrLockNotAcquired)
}

func TestEmbeddedClient_DMap_Lock_ErrNoSuchLock(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := "lock.key.test"

	lx, err := dm.Lock(ctx, key, time.Second)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.ErrorIs(t, err, ErrNoSuchLock)
}

func TestEmbeddedClient_DMap_LockWithTimeout(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := "lock.key.test"

	lx, err := dm.LockWithTimeout(ctx, key, 5*time.Second, time.Second)
	require.NoError(t, err)

	err = lx.Unlock(ctx)
	require.NoError(t, err)
}

func TestEmbeddedClient_DMap_LockWithTimeout_Timeout(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := "lock.key.test"

	lx, err := dm.LockWithTimeout(ctx, key, time.Millisecond, time.Second)
	require.NoError(t, err)

	<-time.After(2 * time.Millisecond)

	err = lx.Unlock(ctx)
	require.ErrorIs(t, err, ErrNoSuchLock)
}

func TestEmbeddedClient_DMap_LockWithTimeout_ErrLockNotAcquired(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		_, err = dm.LockWithTimeout(ctx, key, 10*time.Second, time.Second)
		require.NoError(t, err)

		_, err = dm.LockWithTimeout(ctx, key, 10*time.Second, time.Millisecond)
		require.ErrorIs(t, err, ErrLockNotAcquired)
	})

	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		_, err = dm.LockWithTimeout(ctx, key, 10*time.Second, time.Second)
		require.NoError(t, err)

		_, err = dm.LockWithTimeout(ctx, key, 10*time.Second, time.Millisecond)
		require.ErrorIs(t, err, ErrLockNotAcquired)
	})
}

func TestEmbeddedClient_DMap_LockWithTimeout_ErrNoSuchLock(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, time.Second, time.Second)
		require.NoError(t, err)

		err = lx.Unlock(ctx)
		require.NoError(t, err)

		err = lx.Unlock(ctx)
		require.ErrorIs(t, err, ErrNoSuchLock)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, time.Second, time.Second)
		require.NoError(t, err)

		err = lx.Unlock(ctx)
		require.NoError(t, err)

		err = lx.Unlock(ctx)
		require.ErrorIs(t, err, ErrNoSuchLock)
	})
}

func TestEmbeddedClient_DMap_LockWithTimeout_ErrNoSuchLock_Timeout(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, time.Millisecond, time.Second)
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		err = lx.Unlock(ctx)
		require.ErrorIs(t, err, ErrNoSuchLock)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, time.Millisecond, time.Second)
		require.NoError(t, err)

		<-time.After(time.Millisecond)

		err = lx.Unlock(ctx)
		require.ErrorIs(t, err, ErrNoSuchLock)
	})
}

func TestEmbeddedClient_DMap_LockWithTimeout_Then_Lease(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, 50*time.Millisecond, time.Second)
		require.NoError(t, err)

		// Expand its timeout value
		err = lx.Lease(ctx, time.Hour)
		require.NoError(t, err)

		<-time.After(100 * time.Millisecond)

		_, err = dm.Lock(ctx, key, time.Millisecond)
		require.ErrorIs(t, err, ErrLockNotAcquired)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		ctx := context.Background()
		key := "lock.key.test"

		lx, err := dm.LockWithTimeout(ctx, key, 50*time.Millisecond, time.Second)
		require.NoError(t, err)

		// Expand its timeout value
		err = lx.Lease(ctx, time.Hour)
		require.NoError(t, err)

		<-time.After(100 * time.Millisecond)

		_, err = dm.Lock(ctx, key, time.Millisecond)
		require.ErrorIs(t, err, ErrLockNotAcquired)
	})
}

func TestEmbeddedClient_RoutingTable_Standalone(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))
		config := testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)

		cluster := newTestCluster(t)
		db := cluster.addMemberWithConfig(t, config)

		e := db.NewEmbeddedClient()
		rt, err := e.RoutingTable(context.Background())
		require.NoError(t, err)
		require.Len(t, rt, int(db.config.PartitionCount))
		for _, route := range rt {
			require.Len(t, route.PrimaryOwners, 1)
			require.Equal(t, db.rt.This().String(), route.PrimaryOwners[0])
			require.Len(t, route.ReplicaOwners, 0)
		}
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		rt, err := e.RoutingTable(context.Background())
		require.NoError(t, err)
		require.Len(t, rt, int(db.config.PartitionCount))
		for _, route := range rt {
			require.Len(t, route.PrimaryOwners, 1)
			require.Equal(t, db.rt.This().String(), route.PrimaryOwners[0])
			require.Len(t, route.ReplicaOwners, 0)
		}
	})
}

// waitForRoutingTableOwners blocks until the routing table served through e
// covers every partition and spreads the primary partitions across exactly
// owners distinct members. The coordinator redistributes partitions
// asynchronously after a node joins, so a member that has just started may
// still be served a table computed before its join.
func waitForRoutingTableOwners(t *testing.T, e *EmbeddedClient, partitionCount, owners int) {
	t.Helper()

	// Generous deadline: the redistribution after a join is markedly slower on
	// starved CI runners and under the race detector. The wait returns as soon
	// as the condition holds.
	require.Eventually(t, func() bool {
		rt, err := e.RoutingTable(context.Background())
		if err != nil || len(rt) != partitionCount {
			return false
		}

		distinct := make(map[string]struct{})
		for _, route := range rt {
			for _, owner := range route.PrimaryOwners {
				distinct[owner] = struct{}{}
			}
		}

		return len(distinct) == owners
	}, 30*time.Second, 50*time.Millisecond)
}

func TestEmbeddedClient_RoutingTable_Cluster(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))

		cluster := newTestCluster(t)
		cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS)) // Cluster coordinator
		<-time.After(250 * time.Millisecond)

		cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))

		db2 := cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))
		e := db2.NewEmbeddedClient()

		waitForRoutingTableOwners(t, e, int(db2.config.PartitionCount), 3)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)

		cluster.addMember(t) // Cluster coordinator
		<-time.After(250 * time.Millisecond)

		cluster.addMember(t)
		db2 := cluster.addMember(t)

		e := db2.NewEmbeddedClient()
		waitForRoutingTableOwners(t, e, int(db2.config.PartitionCount), 3)
	})
}

func TestEmbeddedClient_Member(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))

		db := cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))
		cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))

		e := db.NewEmbeddedClient()
		members, err := e.Members(context.Background())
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
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)
		cluster.addMember(t)

		e := db.NewEmbeddedClient()
		members, err := e.Members(context.Background())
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
	})
}

func TestEmbeddedClient_Ping(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))

		db := cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))

		e := db.NewEmbeddedClient()
		ctx := context.Background()
		response, err := e.Ping(ctx, db.rt.This().String(), "")
		require.NoError(t, err)
		require.Equal(t, DefaultPingResponse, response)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		ctx := context.Background()
		response, err := e.Ping(ctx, db.rt.This().String(), "")
		require.NoError(t, err)
		require.Equal(t, DefaultPingResponse, response)
	})
}

func TestEmbeddedClient_Ping_WithMessage(t *testing.T) {
	t.Run("With TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		conf := autotls.Config{AutoTLS: true}
		require.NoError(t, autotls.Setup(&conf))

		db := cluster.addMemberWithConfig(t, testutil.NewConfigWithTLS(t, conf.ServerTLS, conf.ClientTLS))

		e := db.NewEmbeddedClient()
		ctx := context.Background()
		message := "Olric is the best"
		response, err := e.Ping(ctx, db.rt.This().String(), message)
		require.NoError(t, err)
		require.Equal(t, message, response)
	})
	t.Run("Without TLS", func(t *testing.T) {
		cluster := newTestCluster(t)
		db := cluster.addMember(t)

		e := db.NewEmbeddedClient()
		ctx := context.Background()
		message := "Olric is the best"
		response, err := e.Ping(ctx, db.rt.This().String(), message)
		require.NoError(t, err)
		require.Equal(t, message, response)
	})
}

func TestEmbeddedClient_DMap_Put_PX_With_NX(t *testing.T) {
	cluster := newTestCluster(t)
	db0 := cluster.addMember(t)
	db1 := cluster.addMember(t)

	ctx := context.Background()
	e := db0.NewEmbeddedClient()
	dm0, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	err = dm0.Put(ctx, "mykey", "myvalue", PX(time.Minute), NX())
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	e = db1.NewEmbeddedClient()
	dm1, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	gr, err := dm1.Get(ctx, "mykey")
	require.NoError(t, err)
	assert.NotZero(t, gr.TTL())
}

func TestEmbeddedDMap_Name(t *testing.T) {
	dm := &EmbeddedDMap{name: "mydmap"}
	require.Equal(t, "mydmap", dm.Name())
}

func TestEmbeddedClient_RefreshMetadata(t *testing.T) {
	e := &EmbeddedClient{}
	require.NoError(t, e.RefreshMetadata(context.TODO()))
}
func TestOlric_embeddedClusterClient(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	// Call it concurrently. Creation is single-flighted under clusterClientMtx,
	// so every caller has to observe the very same client.
	var errGr errgroup.Group
	clients := make([]*ClusterClient, 20)
	for i := 0; i < len(clients); i++ {
		errGr.Go(func() error {
			cc, err := db.embeddedClusterClient()
			clients[i] = cc
			return err
		})
	}
	require.NoError(t, errGr.Wait())

	require.NotNil(t, db.clusterClient)
	for _, cc := range clients {
		require.Same(t, db.clusterClient, cc)
	}
}

// A fresh EmbeddedDMap per NewDMap call must not mean a fresh cluster client per
// NewDMap call: the client is owned by the member, not by the DMap.
func TestEmbeddedDMap_Pipeline_SharesTheMemberClusterClient(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	for i := 0; i < 5; i++ {
		dm, err := e.NewDMap("mydmap")
		require.NoError(t, err)

		pipe, err := dm.Pipeline()
		require.NoError(t, err)
		pipe.Close()
	}

	require.NotNil(t, db.clusterClient)
	require.Same(t, db.clusterClient, mustEmbeddedClusterClient(t, db))
}

func mustEmbeddedClusterClient(t *testing.T, db *Olric) *ClusterClient {
	t.Helper()
	cc, err := db.embeddedClusterClient()
	require.NoError(t, err)
	return cc
}

// Shutdown has to reclaim the cluster client the member created, so its routing
// table fetcher and connection pools cannot outlive the member.
func TestOlric_Shutdown_ClosesTheEmbeddedClusterClient(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)
	require.NoError(t, dm.Put(context.Background(), "mykey", "myvalue"))

	// Both entry points that spin up the shared client.
	i, err := dm.Scan(context.Background())
	require.NoError(t, err)
	i.Close()

	pipe, err := dm.Pipeline()
	require.NoError(t, err)
	pipe.Close()

	cc := db.clusterClient
	require.NotNil(t, cc)
	require.NoError(t, cc.ctx.Err(), "the fetcher must still be running before shutdown")

	require.NoError(t, db.Shutdown(context.Background()))

	// The fetcher goroutine is gone and the pools are closed.
	require.Error(t, cc.ctx.Err())
	require.Empty(t, cc.client.Addresses())

	// The gate is shut: a late Scan cannot resurrect a client behind the teardown.
	_, err = db.embeddedClusterClient()
	require.ErrorIs(t, err, ErrMemberClosing)
	require.Nil(t, db.clusterClient)
}

// A departed member's address must leave the embedded cluster client's
// round-robin rotation. Nothing but the routing table's node-leave hook prunes
// that pool, and a stale address makes every Nth pick of a Pick-based command
// (routing table fetches during Scan, Members, Delete, Destroy) dial a dead
// peer. On a loopback network such a pick fails instantly with a TCP reset,
// but on a packet-dropping network (a deleted Kubernetes pod) it burns the
// full dial timeout, so the invariant asserted here is rotation membership,
// which is environment-independent.
func TestOlric_EmbeddedClusterClient_PrunesDeadMemberOnNodeLeave(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)

	cc := mustEmbeddedClusterClient(t, db1)

	// The cluster client discovers every member at construction time.
	db2Addr := db2.rt.This().String()
	require.Contains(t, cc.client.Addresses(), db2Addr)

	require.NoError(t, db2.Shutdown(context.Background()))

	// Memberlist delivers NodeLeave, the hook closes the departed member's
	// connection pool and takes its address out of the rotation.
	require.Eventually(t, func() bool {
		_, ok := cc.client.Addresses()[db2Addr]
		return !ok
	}, 10*time.Second, 100*time.Millisecond)

	// The member's own address must survive the prune.
	require.Contains(t, cc.client.Addresses(), db1.rt.This().String())
}

// Ban/restore round-trip through the member's node-leave and node-join hooks,
// observed through Pick: a banned address stays out of the round-robin
// rotation even when a stale routing table Get re-registers it, and a
// restored address rejoins the rotation.
func TestOlric_EmbeddedClusterClientPool_BanAndRestore(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)
	cc := mustEmbeddedClusterClient(t, db)

	// An address that cannot collide with the member's own as a substring.
	deadAddr := "10.255.255.255:3320"
	db.pruneEmbeddedClusterClientPool(deadAddr)

	// A Get during the ban (a stale routing table snapshot) registers the
	// address but must not put it into the rotation.
	require.NotNil(t, cc.client.Get(deadAddr))
	require.Contains(t, cc.client.Addresses(), deadAddr)
	for i := 0; i < 20; i++ {
		rc, err := cc.client.Pick()
		require.NoError(t, err)
		require.NotContains(t, rc.String(), deadAddr)
	}

	// The member came back: the join hook lifts the ban and the address
	// rejoins the rotation.
	db.restoreEmbeddedClusterClientPool(deadAddr)
	seen := false
	for i := 0; i < 20; i++ {
		rc, err := cc.client.Pick()
		require.NoError(t, err)
		if strings.Contains(rc.String(), deadAddr) {
			seen = true
			break
		}
	}
	require.True(t, seen, "a restored address must rejoin the rotation")
}

// The hooks run on membership events regardless of whether a Scan or Pipeline
// ever created the shared cluster client; they must tolerate its absence.
func TestOlric_EmbeddedClusterClientPoolHooks_NoClient(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	require.Nil(t, db.clusterClient)
	db.pruneEmbeddedClusterClientPool("127.0.0.1:3320")
	db.restoreEmbeddedClusterClientPool("127.0.0.1:3320")
	require.Nil(t, db.clusterClient)
}

func TestEmbeddedClient_Errors_After_Shutdown(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dmc, err := e.NewDMap("mydmap")
	require.NoError(t, err)
	dm := dmc.(*EmbeddedDMap)

	// Shut down the node. The cleanup registered by newTestCluster tolerates
	// double Shutdown calls.
	require.NoError(t, db.Shutdown(context.Background()))

	ctx := context.Background()

	// setOrGetClusterClient cannot create a new cluster client because the
	// local node does not accept connections anymore.
	_, err = dm.Pipeline()
	require.Error(t, err)

	// Scan creates its own cluster client and fails for the same reason.
	_, err = dm.Scan(ctx)
	require.Error(t, err)
}

func TestEmbeddedClient_Errors_Not_Started(t *testing.T) {
	// A node that has been created but not started cannot satisfy the member
	// count quorum, so it is not operable.
	c := testutil.NewConfig()
	db, err := New(c)
	require.NoError(t, err)
	require.NotNil(t, db)

	e := db.NewEmbeddedClient()

	_, err = e.Stats(context.Background(), "127.0.0.1:3320")
	require.ErrorIs(t, err, ErrClusterQuorum)

	_, err = e.NewDMap("mydmap")
	require.Error(t, err)
}

func TestEmbeddedClient_NewDMap_WithOptions(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap", StorageEntryImplementation(func() storage.Entry {
		return entry.New()
	}))
	require.NoError(t, err)
	require.Equal(t, "mydmap", dm.Name())
}

func TestEmbeddedClient_DMap_GetPut_Error(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	type unsupported struct{ A int }
	_, err = dm.GetPut(context.Background(), "mykey", unsupported{A: 1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "can't marshal")
}

func TestEmbeddedClient_Stats_Remote_CollectRuntime(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)
	db2 := cluster.addMember(t)

	<-time.After(250 * time.Millisecond)

	e := db.NewEmbeddedClient()
	s, err := e.Stats(context.Background(), db2.rt.This().String(), CollectRuntime())
	require.NoError(t, err)
	require.NotNil(t, s.Runtime)
	require.Equal(t, db2.rt.This().String(), s.Member.String())
}

func TestEmbeddedClient_Stats_DeadAddress(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	deadAddr := getDeadAddr(t)
	e := db.NewEmbeddedClient()
	_, err := e.Stats(context.Background(), deadAddr)
	require.ErrorIs(t, err, ErrConnRefused)
}

func TestEmbeddedClient_Ping_Error(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	deadAddr := getDeadAddr(t)
	e := db.NewEmbeddedClient()
	_, err := e.Ping(context.Background(), deadAddr, "")
	require.Error(t, err)
}

// Regression test for https://github.com/Tochemey/olric/issues/47. A read
// forwarded to the partition owner under a context bounded by the caller must
// keep the identity of the context error when that deadline expires, instead
// of the bare "deadline exceeded" text the protocol layer used to rebuild.
func TestEmbeddedClient_DMap_Get_ContextDeadline(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)
	waitForClusterSize(t, []*Olric{db1, db2}, 2)

	// The read must leave this member, so pick a key whose partition db2 owns.
	var key string
	require.Eventually(t, func() bool {
		for i := 0; i < 1000; i++ {
			candidate := fmt.Sprintf("mykey-%d", i)
			hkey := partitions.HKey(db1.hashFunc, "mydmap", candidate)
			if !db1.primary.PartitionByHKey(hkey).Owner().CompareByName(db1.rt.This()) {
				key = candidate
				return true
			}
		}

		return false
	}, 30*time.Second, 100*time.Millisecond)

	e := db1.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	_, err = dm.Get(ctx, key)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// fnvHasher hashes with FNV-1a so tests can compare it with the default hasher.
type fnvHasher struct{}

// Sum64 returns the 64-bit FNV-1a hash of key.
func (fnvHasher) Sum64(key []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(key)
	return h.Sum64()
}

// keyWithDistinctPartitions returns a key of dmap that the default hasher and
// fnvHasher map to different partitions, so a test can tell which hasher
// placed it.
func keyWithDistinctPartitions(t *testing.T, dmap string, partitionCount uint64) string {
	t.Helper()

	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("mykey-%d", i)
		if partitions.HKey(hasher.NewDefaultHasher(), dmap, key)%partitionCount != partitions.HKey(fnvHasher{}, dmap, key)%partitionCount {
			return key
		}
	}

	t.Fatal("no key maps to different partitions under the two hashers")
	return ""
}

// Regression test for https://github.com/Tochemey/olric/issues/53. Two
// instances with different hashers in one process must each place keys in the
// partition their own hasher selects, whichever instance started first.
func TestEmbeddedClient_DMap_UsesConfiguredHasher(t *testing.T) {
	ctx := context.Background()

	for _, h := range []hasher.Hasher{hasher.NewDefaultHasher(), fnvHasher{}} {
		c := testutil.NewConfig()
		c.Hasher = h
		db := newTestCluster(t).addMemberWithConfig(t, c)

		key := keyWithDistinctPartitions(t, "mydmap", c.PartitionCount)
		dm, err := db.NewEmbeddedClient().NewDMap("mydmap")
		require.NoError(t, err)
		require.NoError(t, dm.Put(ctx, key, "value"))

		resp, err := dm.Get(ctx, key)
		require.NoError(t, err)
		require.Equal(t, partitions.HKey(h, "mydmap", key)%c.PartitionCount, resp.Partition())
	}
}

// Owner must name the member Put sends the key to: the primary owner of the
// partition this member's hasher selects, read from the local partition table.
// The cluster runs a custom hasher so that hashing with any other one fails.
func TestEmbeddedDMap_Owner(t *testing.T) {
	newConfig := func() *config.Config {
		c := testutil.NewConfig()
		c.Hasher = fnvHasher{}
		return c
	}

	cluster := newTestCluster(t)
	db1 := cluster.addMemberWithConfig(t, newConfig())
	db2 := cluster.addMemberWithConfig(t, newConfig())
	waitForClusterSize(t, []*Olric{db1, db2}, 2)

	e := db1.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	// db1 is the coordinator, so its RoutingTable is the local table.
	rt, err := e.RoutingTable(context.Background())
	require.NoError(t, err)

	var remote bool
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("mykey-%d", i)
		owner, err := dm.(*EmbeddedDMap).Owner(key)
		require.NoError(t, err)

		partID := partitions.HKey(db1.hashFunc, "mydmap", key) % db1.config.PartitionCount
		primaryOwners := rt[partID].PrimaryOwners
		require.Equal(t, primaryOwners[len(primaryOwners)-1], owner.Name)
		require.Equal(t, owner.Name == db1.rt.This().String(), owner.Coordinator)

		if owner.Name == db2.rt.This().String() {
			remote = true
		}
	}

	require.True(t, remote, "no key is owned by the other member")
}

// Owner must not block or panic before the member has a routing table.
func TestEmbeddedDMap_Owner_NotBootstrapped(t *testing.T) {
	c := testutil.NewConfig()
	require.NoError(t, c.Sanitize())
	require.NoError(t, c.Validate())

	db, err := New(c)
	require.NoError(t, err)
	t.Cleanup(db.cancel)

	dm := &EmbeddedDMap{client: db.NewEmbeddedClient(), name: "mydmap"}
	_, err = dm.Owner("mykey")
	require.ErrorIs(t, err, ErrNotBootstrapped)
}

// keyOwnedByOther returns a key of dmap whose partition, as db sees it, is
// owned by another member, so an operation on it from db leaves the member.
func keyOwnedByOther(t *testing.T, db *Olric, dmap string) string {
	t.Helper()

	var key string
	require.Eventually(t, func() bool {
		for i := 0; i < 1000; i++ {
			candidate := fmt.Sprintf("mykey-%d", i)
			hkey := partitions.HKey(db.hashFunc, dmap, candidate)
			if !db.primary.PartitionByHKey(hkey).Owner().CompareByName(db.rt.This()) {
				key = candidate
				return true
			}
		}

		return false
	}, 30*time.Second, 100*time.Millisecond)

	return key
}

func TestEmbeddedClient_DMap_CompareAndSwap(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()

	swapped, current, err := dm.CompareAndSwap(ctx, "mykey", nil, "v1", PX(time.Hour))
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", nil, "v2")
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)

	value, err := current.String()
	require.NoError(t, err)
	require.Equal(t, "v1", value)

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.NotZero(t, gr.TTL())

	swapped, current, err = dm.CompareAndSwap(ctx, "mykey", gr.RawValue(), "v2")
	require.NoError(t, err)
	require.True(t, swapped)
	require.Nil(t, current)

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)

	value, err = gr.String()
	require.NoError(t, err)
	require.Equal(t, "v2", value)

	_, _, err = dm.CompareAndSwap(ctx, "mykey", nil, struct{}{})
	require.Error(t, err)
}

func TestConvertDMapError_NotPartitionOwner(t *testing.T) {
	require.ErrorIs(t, convertDMapError(dmap.ErrNotPartitionOwner), ErrNotPartitionOwner)
}

// TestEmbeddedClient_DMap_Get_ValueIsACopy guards that a read on the owner
// hands out its own copy of the value: a raw value kept to pass back to
// CompareAndSwap, or bytes a caller changes, must not share memory with the
// storage, which later writes and compaction reuse.
func TestEmbeddedClient_DMap_Get_ValueIsACopy(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, dm.Put(ctx, "mykey", []byte("value")))

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)
	gr.RawValue()[0] = 'X'

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)
	b, err := gr.Byte()
	require.NoError(t, err)
	b[1] = 'Y'

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)
	require.Equal(t, []byte("value"), gr.RawValue())
}

func TestEmbeddedClient_DMap_CompareAndSwap_EmptyValue(t *testing.T) {
	cluster := newTestCluster(t)
	db := cluster.addMember(t)

	e := db.NewEmbeddedClient()
	dm, err := e.NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, dm.Put(ctx, "mykey", ""))

	gr, err := dm.Get(ctx, "mykey")
	require.NoError(t, err)

	// The raw value of an empty string has no bytes, and passing it back must
	// still compare against the value rather than ask for an absent key.
	swapped, _, err := dm.CompareAndSwap(ctx, "mykey", gr.RawValue(), "v1")
	require.NoError(t, err)
	require.True(t, swapped)

	gr, err = dm.Get(ctx, "mykey")
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "v1", value)
}

func TestEmbeddedClient_DMap_CompareAndSwap_CrossNode(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)
	waitForClusterSize(t, []*Olric{db1, db2}, 2)

	dm1, err := db1.NewEmbeddedClient().NewDMap("mydmap")
	require.NoError(t, err)
	dm2, err := db2.NewEmbeddedClient().NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := keyOwnedByOther(t, db1, "mydmap")

	swapped, _, err := dm1.CompareAndSwap(ctx, key, nil, "from-db1")
	require.NoError(t, err)
	require.True(t, swapped)

	gr, err := dm2.Get(ctx, key)
	require.NoError(t, err)

	value, err := gr.String()
	require.NoError(t, err)
	require.Equal(t, "from-db1", value)

	// db1 does not own the key, so the owner answers the mismatch and the
	// current value travels back over the wire.
	swapped, current, err := dm1.CompareAndSwap(ctx, key, nil, "from-db1-again")
	require.NoError(t, err)
	require.False(t, swapped)
	require.NotNil(t, current)

	value, err = current.String()
	require.NoError(t, err)
	require.Equal(t, "from-db1", value)

	swapped, _, err = dm2.CompareAndSwap(ctx, key, gr.RawValue(), "from-db2")
	require.NoError(t, err)
	require.True(t, swapped)

	gr, err = dm1.Get(ctx, key)
	require.NoError(t, err)

	value, err = gr.String()
	require.NoError(t, err)
	require.Equal(t, "from-db2", value)
}

func TestEmbeddedClient_DMap_CompareAndSwap_ConcurrentTwoNodes(t *testing.T) {
	cluster := newTestCluster(t)
	db1 := cluster.addMember(t)
	db2 := cluster.addMember(t)
	waitForClusterSize(t, []*Olric{db1, db2}, 2)

	dm1, err := db1.NewEmbeddedClient().NewDMap("mydmap")
	require.NoError(t, err)
	dm2, err := db2.NewEmbeddedClient().NewDMap("mydmap")
	require.NoError(t, err)

	ctx := context.Background()
	key := keyOwnedByOther(t, db1, "mydmap")
	require.NoError(t, dm1.Put(ctx, key, 0))

	const increments = 50

	increment := func(dm DMap) error {
		for i := 0; i < increments; i++ {
			for {
				gr, err := dm.Get(ctx, key)
				if err != nil {
					return err
				}

				counter, err := gr.Int()
				if err != nil {
					return err
				}

				swapped, _, err := dm.CompareAndSwap(ctx, key, gr.RawValue(), counter+1)
				if err != nil {
					return err
				}

				if swapped {
					break
				}
			}
		}

		return nil
	}

	var errGr errgroup.Group
	errGr.Go(func() error { return increment(dm1) })
	errGr.Go(func() error { return increment(dm2) })
	require.NoError(t, errGr.Wait())

	gr, err := dm1.Get(ctx, key)
	require.NoError(t, err)

	counter, err := gr.Int()
	require.NoError(t, err)
	require.Equal(t, 2*increments, counter)
}
