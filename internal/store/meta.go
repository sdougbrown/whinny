package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
)

// MetaQuietUntil is the quiet gate's unix-seconds timestamp key.
const MetaQuietUntil = "quiet_until"

// QuietUntil returns the quiet gate timestamp, or zero when unset.
func (s *Store) QuietUntil(ctx context.Context) (int64, error) {
	value, err := s.GetMeta(ctx, MetaQuietUntil)
	if err != nil || value == "" {
		return 0, err
	}
	until, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("quiet_until: %w", err)
	}
	return until, nil
}

// SetQuietUntil sets the quiet gate timestamp; zero clears it.
func (s *Store) SetQuietUntil(ctx context.Context, until int64) error {
	if until == 0 {
		return s.SetMeta(ctx, MetaQuietUntil, "")
	}
	return s.SetMeta(ctx, MetaQuietUntil, strconv.FormatInt(until, 10))
}

// SetMeta upserts the value for key.
func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO meta (key, value) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		key, value)
	return err
}

// GetMeta returns the value for key, or "" when unset.
func (s *Store) GetMeta(ctx context.Context, key string) (string, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}
