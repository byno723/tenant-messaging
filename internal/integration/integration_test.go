package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	"github.com/example/multi-tenant-messaging-go/internal/storage"
)

func TestPostgresMigrate(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)

	resource, err := pool.Run("postgres", "15", []string{"POSTGRES_PASSWORD=app", "POSTGRES_USER=app", "POSTGRES_DB=app"})
	require.NoError(t, err)
	defer pool.Purge(resource)

	var store *storage.Store
	err = pool.Retry(func() error {
		var e error
		store, e = storage.New(context.Background(), "postgres://app:app@localhost:"+resource.GetPort("5432/tcp")+"/app?sslmode=disable")
		return e
	})
	require.NoError(t, err)
	defer store.Close()

	err = store.Migrate(context.Background(), `CREATE TABLE IF NOT EXISTS messages(id uuid primary key, tenant_id uuid not null, payload jsonb, created_at timestamptz default now()) PARTITION BY LIST (tenant_id);`)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = store.CreateTenantPartition(ctx, "00000000-0000-0000-0000-000000000001")
	require.NoError(t, err)
}
