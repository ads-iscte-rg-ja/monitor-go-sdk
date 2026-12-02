// Package monitorsdk lets an application report its errors, and its deaths, to
// the Monitor through the agent on its host (monitor-remote).
//
// Open returns a Client bound to one application and environment. Client.Log
// records an error; Client.Close is the clean exit. Collection, delivery to
// central, retries and housekeeping belong to monitor-remote. How the SDK
// reaches remote (today, the SQLite buffer that remote prepares) is not part
// of the API (ADR-0025).
package monitorsdk

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	// Registers the "sqlite3" driver used to open remote's buffer.
	_ "github.com/mattn/go-sqlite3"
)

// openBuffer opens an existing buffer without creating tables or running
// migrations. monitor-remote (or its initialization command) prepares it.
func openBuffer(path string) (*sql.DB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("SQLite path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: abs}
	q := u.Query()
	q.Set("mode", "rw")
	q.Set("_busy_timeout", "5000")
	q.Set("_foreign_keys", "on")
	q.Set("_synchronous", "FULL")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open prepared monitor database: %w", err)
	}
	for _, table := range []struct{ name, column string }{{"error_logs", "id"}, {"delivery_status", "record_id"}} {
		if err := requireIntegerColumn(ctx, db, table.name, table.column); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func requireIntegerColumn(ctx context.Context, db *sql.DB, table, column string) error {
	// Table names are fixed application constants, not caller input.
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var index, notNull, primaryKey int
		var name, kind string
		var defaultValue any
		if err := rows.Scan(&index, &name, &kind, &notNull, &defaultValue, &primaryKey); err != nil {
			return err
		}
		// Record IDs (error_logs.id, app_instances.id) must be the primary key.
		if name == column && strings.EqualFold(kind, "INTEGER") && (column != "id" || primaryKey == 1) {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return fmt.Errorf("monitor database is not initialized with the current remote schema (%s.%s must be INTEGER)", table, column)
}

// writeRecord atomically writes the error and its pending-delivery entry and
// returns the record's source ID.
func writeRecord(ctx context.Context, db *sql.DB, r record) (int64, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	result, err := tx.ExecContext(ctx, `INSERT INTO error_logs(app_name,environment,level,message,stack_trace,metadata,created_at) VALUES(?,?,?,?,?,?,?)`,
		r.app, r.environment, r.level, r.message, r.stackTrace, string(r.metadata), timestamp(r.createdAt))
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO delivery_status(record_type,record_id,queued_at) VALUES('error_log',?,?)`, id, timestamp(time.Now())); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

// ConnectDB opens an existing buffer prepared by monitor-remote.
//
// Deprecated: use Open, which hides the buffer behind a Client and also
// reports the application's deaths. ConnectDB will be removed in v0.4.0.
func ConnectDB(path string) (*sql.DB, error) { return openBuffer(path) }

// LogError atomically writes the error and its pending-delivery entry,
// returning the source ID. It applies the same checks as Client.Log.
//
// Deprecated: use Client.Log. LogError will be removed in v0.4.0.
func LogError(ctx context.Context, db *sql.DB, app, environment, level, message string, details ...ErrorDetails) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("database is required")
	}
	r, err := newRecord(app, environment, level, message, details, time.Now().UTC())
	if err != nil {
		return 0, err
	}
	return writeRecord(ctx, db, r)
}
