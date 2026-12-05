package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestRequestMetricsReplayReorderRestartAndEpoch(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metrics.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	s := model.RequestMetricSnapshot{Node: "mac", RunEpoch: "epoch1", TurnID: "turn", Runner: "codex",
		Provider: "ferry", Minute: time.Now().Unix() / 60 * 60, OK: 5, Err: 2, HTTP: 2, FairShare: 1}
	write := func(snapshots ...model.RequestMetricSnapshot) {
		t.Helper()
		if err := db.UpsertRequestMetrics(ctx, snapshots); err != nil {
			t.Fatal(err)
		}
	}
	check := func(ok, failures int64, revision string) {
		t.Helper()
		var actualOK, actualErr int64
		if err := db.ReadDB.QueryRow("SELECT SUM(ok),SUM(err) FROM model_request_metrics_1m").Scan(&actualOK, &actualErr); err != nil || actualOK != ok || actualErr != failures {
			t.Fatal(actualOK, actualErr, err)
		}
		if actual, err := db.Meta(ctx, "health_error_revision"); err != nil || actual != revision {
			t.Fatal("revision changed without a net error increase", actual, err)
		}
	}
	write(s, s)
	check(5, 2, "1")
	older := s
	older.OK, older.Err, older.HTTP = 1, 1, 1
	write(older, s, older)
	check(5, 2, "1")
	s.OK = 8
	write(s)
	check(8, 2, "1")
	s.Err, s.HTTP = 3, 3
	write(s)
	check(8, 3, "2")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	write(s, older)
	check(8, 3, "2")
	s.RunEpoch = "epoch2"
	write(s, s)
	check(16, 6, "3")
	var count int
	for _, table := range []string{"model_health", "model_health_1m"} {
		if err := db.ReadDB.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatal("request data leaked into turn history", table, count, err)
		}
	}
	bad := s
	bad.OK = -1
	s.Err++
	if err := db.UpsertRequestMetrics(ctx, []model.RequestMetricSnapshot{s, bad}); err == nil {
		t.Fatal("invalid counter accepted")
	}
	check(16, 6, "3")
	stale := s
	stale.Minute -= 49 * 3600
	// Simulate an old row already present before the retention sweep.
	if _, err := db.WriteDB.Exec(`INSERT INTO model_request_metrics_1m
(node,run_epoch,turn_id,runner,provider,model,minute) VALUES('mac','old','old','codex','','default',?)`, stale.Minute); err != nil {
		t.Fatal(err)
	}
	write(stale)
	if err := db.ReadDB.QueryRow("SELECT COUNT(*) FROM model_request_metrics_1m WHERE minute<?", s.Minute-48*3600).Scan(&count); err != nil || count != 0 {
		t.Fatal("stale replay survived retention", count, err)
	}
	check(16, 6, "3")
	var name string
	if err := db.ReadDB.QueryRow("SELECT model FROM model_request_metrics_1m LIMIT 1").Scan(&name); err != nil || name != "default" {
		t.Fatal(name, err)
	}
}

func tableDigests(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name!='meta' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	rows.Close()
	digests := make(map[string]string)
	for _, name := range names {
		rows, err := db.Query(fmt.Sprintf(`SELECT * FROM "%s" ORDER BY rowid`, name))
		if err != nil {
			t.Fatal(err)
		}
		columns, _ := rows.Columns()
		values, pointers := make([]any, len(columns)), make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		hash := sha256.New()
		for rows.Next() {
			if err := rows.Scan(pointers...); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(hash, "%#v\n", values)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		digests[name] = fmt.Sprintf("%x", hash.Sum(nil))
	}
	return digests
}

func verifyV7Migration(t *testing.T, path string) {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 6 {
		t.Fatal("expected schema 6 input", version, err)
	}
	before := tableDigests(t, db)
	if err := Migrate(ctx, db, migrations, SchemaVersion, filepath.Join(t.TempDir(), "pre-v7.db")); err != nil {
		t.Fatal(err)
	}
	after := tableDigests(t, db)
	delete(after, "model_request_metrics_1m")
	if !reflect.DeepEqual(before, after) {
		t.Fatal("migration changed existing business tables")
	}
	var integrity, compat string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatal(integrity, err)
	}
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 7 {
		t.Fatal(version, err)
	}
	if err := db.QueryRow("SELECT value FROM meta WHERE key='compat_min'").Scan(&compat); err != nil || compat != "7" {
		t.Fatal(compat, err)
	}
	if err := Migrate(ctx, db, migrations, 6, "unused"); err == nil {
		t.Fatal("schema 6 writer accepted schema 7")
	}
	t.Logf("schema 6 -> 7; integrity_check=ok; %d existing business table digests unchanged", len(before))
}

func TestRequestMigrationFromV6(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema6.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(context.Background(), db, migrations, 6, path+".pre"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	verifyV7Migration(t, path)
}

func TestRequestMigrationProductionCopy(t *testing.T) {
	// Only the explicitly supplied disposable backup may be opened for writing.
	path := os.Getenv("A2A_TEST_MIGRATION_COPY")
	if path == "" {
		t.Skip("requires an offline production backup at /tmp/test-mig-v7.db")
	}
	if path != "/tmp/test-mig-v7.db" {
		t.Fatal("refusing to migrate any other path")
	}
	if source := os.Getenv("A2A_TEST_MIGRATION_SOURCE"); source != "" {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatal("refusing to overwrite an existing backup", err)
		}
		uri := (&url.URL{Scheme: "file", Path: source}).String()
		readonly, err := sql.Open("sqlite", uri+"?mode=ro&_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		defer readonly.Close()
		// VACUUM INTO reads a consistent snapshot, including committed WAL pages.
		// The source connection is mode=ro; only the disposable destination is written.
		defer os.Remove(path)
		destination, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		destination.Close()
		if _, err := readonly.Exec("VACUUM INTO ?", path); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0600); err != nil {
			t.Fatal(err)
		}
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatal("expected a regular backup file", err)
	}
	defer os.Remove(path)
	verifyV7Migration(t, path)
}
