package monitorsdk

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

// The connection options (busy timeout, foreign keys, synchronous FULL) are in
// the DSN, so a connection that database/sql opens later keeps them.
func TestBufferOptionsSurviveReplacementConnections(t *testing.T) {
	schema, err := os.ReadFile(filepath.Join("..", "monitor-remote", "database", "schema.sql"))
	if err != nil {
		t.Fatalf("read remote schema (monitor-remote must be cloned next to this repo): %v", err)
	}
	path := filepath.Join(t.TempDir(), "buffer.db")
	prepare, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepare.Exec(string(schema)); err != nil {
		t.Fatal(err)
	}
	_ = prepare.Close()

	db, err := openBuffer(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, setting := range []struct {
		name string
		want int
	}{{"busy_timeout", 5000}, {"foreign_keys", 1}, {"synchronous", 2}} {
		var value int
		if err := conn.QueryRowContext(context.Background(), "PRAGMA "+setting.name).Scan(&value); err != nil || value != setting.want {
			t.Fatalf("%s=%d want=%d err=%v", setting.name, value, setting.want, err)
		}
	}
}
