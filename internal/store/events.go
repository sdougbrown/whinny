package store

import (
	"context"
	"database/sql"
	"time"
)

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) Seen(ctx context.Context, eventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var seen bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM seen_events WHERE event_id=?)`, eventID).Scan(&seen)
	return seen, err
}
func (s *Store) PruneSeen(ctx context.Context, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM seen_events WHERE seen_at < ?`, now.Add(-7*24*time.Hour).Unix())
	return err
}

// CommitUnordered records the event and all durable effects together.
func (s *Store) CommitUnordered(ctx context.Context, eventID, roomID string, w *Wake, deleteWatchIDs []string, follow *Watch, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO seen_events(event_id, room_id, seen_at) VALUES(?,?,?)`, eventID, roomID, now.Unix()); err != nil {
		return err
	}
	if w != nil {
		w.CreatedAt = now.Unix()
		if _, err := enqueueWake(ctx, tx, *w); err != nil {
			return err
		}
	}
	for _, id := range deleteWatchIDs {
		if _, err := tx.ExecContext(ctx, `DELETE FROM watches WHERE id=?`, id); err != nil {
			return err
		}
	}
	if follow != nil {
		if err := subscribe(ctx, tx, *follow, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}
