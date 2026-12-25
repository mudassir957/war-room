package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mudassir957/war-room/internal/order"
)

//go:embed schema.sql
var schema string

var ErrConflict = errors.New("card was changed by someone else or does not exist")

type Card struct {
	ID      int64  `json:"id"`
	Room    string `json:"room"`
	Title   string `json:"title"`
	Col     string `json:"col"`
	Pos     string `json:"pos"`
	Version int    `json:"version"`
}

type Event struct {
	Room string `json:"room"`
	Seq  int64  `json:"seq"`
	Type string `json:"type"`
	Card Card   `json:"card"`
}

type Store struct{ db *pgxpool.Pool }

func Open(ctx context.Context, url string) (*Store, error) {
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	// The advisory lock stops two replicas creating tables at the same time.
	_, err = db.Exec(ctx, "SELECT pg_advisory_xact_lock(1);\n"+schema)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}

func (s *Store) Close()                         { s.db.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.db.Ping(ctx) }

// write runs a card change and records its event in one transaction.
func (s *Store) write(ctx context.Context, room, typ string, change func(pgx.Tx) (Card, error)) (Event, error) {
	e := Event{Room: room, Type: typ}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return e, err
	}
	defer tx.Rollback(ctx) // does nothing after a successful commit

	err = tx.QueryRow(ctx, `INSERT INTO room_seq VALUES ($1, 1)
		ON CONFLICT (room_id) DO UPDATE SET seq = room_seq.seq + 1
		RETURNING seq`, room).Scan(&e.Seq)
	if err != nil {
		return e, err
	}
	if e.Card, err = change(tx); err != nil {
		return e, err
	}
	data, err := json.Marshal(e.Card)
	if err != nil {
		return e, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO room_events (room_id, seq, type, card)
		VALUES ($1, $2, $3, $4)`, room, e.Seq, typ, data)
	if err != nil {
		return e, err
	}
	return e, tx.Commit(ctx)
}

// Create adds a card at the bottom of a column.
func (s *Store) Create(ctx context.Context, room, title, col string) (Event, error) {
	return s.write(ctx, room, "card_created", func(tx pgx.Tx) (Card, error) {
		c := Card{Room: room, Title: title, Col: col, Version: 1}
		var last string
		err := tx.QueryRow(ctx, `SELECT coalesce(max(pos), '') FROM cards
			WHERE room_id = $1 AND col = $2`, room, col).Scan(&last)
		if err != nil {
			return c, err
		}
		if c.Pos, err = order.Between(last, ""); err != nil {
			return c, err
		}
		err = tx.QueryRow(ctx, `INSERT INTO cards (room_id, title, col, pos)
			VALUES ($1, $2, $3, $4) RETURNING id`, room, title, col, c.Pos).Scan(&c.ID)
		return c, err
	})
}

// Update saves a card only if the caller saw the latest version.
func (s *Store) Update(ctx context.Context, c Card) (Event, error) {
	return s.write(ctx, c.Room, "card_updated", func(tx pgx.Tx) (Card, error) {
		err := tx.QueryRow(ctx, `UPDATE cards
			SET title = $1, col = $2, pos = $3, version = version + 1
			WHERE id = $4 AND room_id = $5 AND version = $6
			RETURNING version`,
			c.Title, c.Col, c.Pos, c.ID, c.Room, c.Version).Scan(&c.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			err = ErrConflict
		}
		return c, err
	})
}

func (s *Store) Cards(ctx context.Context, room string) ([]Card, error) {
	rows, err := s.db.Query(ctx, `SELECT id, room_id, title, col, pos, version
		FROM cards WHERE room_id = $1 ORDER BY col, pos, id`, room)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Card])
}

// Since returns up to 500 events after the given sequence number.
func (s *Store) Since(ctx context.Context, room string, seq int64) ([]Event, error) {
	rows, err := s.db.Query(ctx, `SELECT room_id, seq, type, card FROM room_events
		WHERE room_id = $1 AND seq > $2 ORDER BY seq LIMIT 500`, room, seq)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (e Event, err error) {
		err = r.Scan(&e.Room, &e.Seq, &e.Type, &e.Card)
		return e, err
	})
}