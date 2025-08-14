package storage

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	Pool *pgxpool.Pool
}

type Message struct {
	ID        string    `json:"id"`
	TenantID  string    `json:"tenant_id"`
	Payload   []byte    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

func New(ctx context.Context, url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() {
	if s.Pool != nil {
		s.Pool.Close()
	}
}

func (s *Store) Migrate(ctx context.Context, sql string) error {
	_, err := s.Pool.Exec(ctx, sql)
	return err
}

func (s *Store) CreateTenantPartition(ctx context.Context, tenantID string) error {
	name := fmt.Sprintf("messages_t_%s", tenantID)
	sql := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s PARTITION OF messages
		FOR VALUES IN ('%s');
	`, pgx.Identifier{name}.Sanitize(), tenantID)
	_, err := s.Pool.Exec(ctx, sql)
	return err
}

func (s *Store) DropTenantPartition(ctx context.Context, tenantID string) error {
	name := fmt.Sprintf("messages_t_%s", tenantID)
	sql := fmt.Sprintf(`
		DO $$ BEGIN
			IF to_regclass('%s') IS NOT NULL THEN
				ALTER TABLE messages DETACH PARTITION %s;
				DROP TABLE %s;
			END IF;
		END $$;
	`, name, name, name)
	_, err := s.Pool.Exec(ctx, sql)
	return err
}

func (s *Store) InsertMessage(ctx context.Context, tenantID, id string, payload []byte) error {
	_, err := s.Pool.Exec(ctx,
		"INSERT INTO messages (id, tenant_id, payload) VALUES ($1,$2,$3)",
		id, tenantID, payload)
	return err
}

func encodeCursor(t time.Time, id string) string {
	raw := fmt.Sprintf("%s|%s", t.UTC().Format(time.RFC3339Nano), id)
	return base64.StdEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(c string) (time.Time, string, error) {
	if c == "" {
		return time.Time{}, "", nil
	}
	b, err := base64.StdEncoding.DecodeString(c)
	if err != nil {
		return time.Time{}, "", err
	}
	var tsStr, id string
	fmt.Sscanf(string(b), "%[^|]|%s", &tsStr, &id)
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	return ts, id, err
}

type Page struct {
	Data       []Message `json:"data"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

func (s *Store) ListMessages(ctx context.Context, tenantID, cursor string, limit int) (*Page, error) {
	afterTime, afterID, err := decodeCursor(cursor)
	if err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT id, tenant_id, payload, created_at
		FROM messages
		WHERE tenant_id = $1
		  AND ($2::timestamptz IS NULL OR (created_at, id) > ($2, $3::uuid))
		ORDER BY created_at, id
		LIMIT $4
	`, tenantID, func() *time.Time { if afterTime.IsZero() { return nil } ; return &afterTime }(), afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.TenantID, &m.Payload, &m.CreatedAt); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	var next string
	if len(msgs) == limit {
		last := msgs[len(msgs)-1]
		next = encodeCursor(last.CreatedAt, last.ID)
	}
	return &Page{Data: msgs, NextCursor: next}, rows.Err()
}
