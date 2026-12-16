package main

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Normalize checkout line endings before comparing installations across OSes.
var schemaHash = fmt.Sprintf("%x", sha256.Sum256([]byte(strings.ReplaceAll(schema, "\r\n", "\n"))))

func schemaReady(ctx context.Context, db *pgxpool.Pool) bool {
	var ready bool
	return db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM provider_gate)
 AND to_regclass('bindings') IS NOT NULL AND to_regclass('outbox') IS NOT NULL
 AND to_regprocedure('set_binding(uuid,bigint,text,text)') IS NOT NULL
 AND version=1 AND digest=$1 FROM verifier_schema WHERE singleton`, schemaHash).Scan(&ready) == nil && ready
}

func migrate(ctx context.Context, db *pgxpool.Pool) error {
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// Serialize deployment jobs even when the database is initially empty.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(117034101);
 CREATE TABLE IF NOT EXISTS verifier_schema (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 version integer NOT NULL, digest text NOT NULL)`); err != nil {
			return err
		}
		var installed bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM verifier_schema)").Scan(&installed); err != nil {
			return err
		}
		if installed {
			return nil
		}
		if _, err := tx.Exec(ctx, schema); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO verifier_schema(version,digest) VALUES(1,$1)", schemaHash)
		return err
	})
	if err != nil {
		return fmt.Errorf("migration failed (%s), check connectivity, ownership and schema conflicts", errorType(err))
	}
	if !schemaReady(ctx, db) {
		return errors.New("schema version, digest or required objects do not match")
	}
	return nil
}
