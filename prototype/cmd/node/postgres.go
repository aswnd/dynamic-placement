package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

const postgresSchema = `
CREATE TABLE IF NOT EXISTS durability_object_epochs (
    object_kind TEXT NOT NULL,
    object_id NUMERIC(20, 0) NOT NULL,
    object_epoch BIGINT NOT NULL CHECK (object_epoch > 0),
    sealed BOOLEAN NOT NULL DEFAULT FALSE,
    last_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_sequence >= 0),
    authorized_generation NUMERIC(20, 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (object_kind, object_id, object_epoch),
    CHECK (NOT sealed OR authorized_generation IS NULL)
);

CREATE TABLE IF NOT EXISTS durability_frames (
    object_kind TEXT NOT NULL,
    object_id NUMERIC(20, 0) NOT NULL,
    object_epoch BIGINT NOT NULL CHECK (object_epoch > 0),
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    activation_generation NUMERIC(20, 0) NOT NULL,
    changes BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (object_kind, object_id, object_epoch, sequence),
    FOREIGN KEY (object_kind, object_id, object_epoch)
        REFERENCES durability_object_epochs (object_kind, object_id, object_epoch)
        ON DELETE CASCADE
);
`

const postgresSchemaLockKey int64 = 0x50524f544f545950 // "PROTOTYP"

func initializePostgres(ctx context.Context, pool *pgxpool.Pool) error {
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin PostgreSQL schema initialization: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, postgresSchemaLockKey); err != nil {
		return fmt.Errorf("lock PostgreSQL schema initialization: %w", err)
	}
	if _, err := tx.Exec(ctx, postgresSchema); err != nil {
		return fmt.Errorf("initialize PostgreSQL schema: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit PostgreSQL schema initialization: %w", err)
	}
	return nil
}
