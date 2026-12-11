package storagewrappers

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage/memory"
)

func BenchmarkCachedFindLatestAuthorizationModel(b *testing.B) {
	for name, ttl := range map[string]time.Duration{"ttl_disabled": 0, "ttl_enabled": time.Minute} {
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			inner := memory.New()
			backend, err := NewCachedOpenFGADatastore(inner, 100, WithLatestModelTTL(ttl))
			require.NoError(b, err)
			b.Cleanup(backend.Close)

			storeID := ulid.Make().String()
			require.NoError(b, backend.WriteAuthorizationModel(ctx, storeID, newLatestTestModel()))

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				// Worker-local: the shared benchSink would be a data race under RunParallel.
				var last *openfgav1.AuthorizationModel
				for pb.Next() {
					m, err := backend.FindLatestAuthorizationModel(ctx, storeID)
					if err != nil {
						b.Error(err)
						return
					}
					last = m
				}
				runtime.KeepAlive(last)
			})
		})
	}
}
