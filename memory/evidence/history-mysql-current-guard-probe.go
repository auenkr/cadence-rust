//go:build ignore

// Run from go/ against the stock MySQL schema via the branch-only probe workflow.
package main

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"github.com/go-sql-driver/mysql"
)

const (
	read = "SELECT run_id FROM current_executions WHERE shard_id=? AND domain_id=? AND workflow_id=? FOR UPDATE"
	write = "UPDATE current_executions SET run_id=?,create_request_id=?,state=?,close_status=?,start_version=?,last_write_version=? WHERE shard_id=? AND domain_id=? AND workflow_id=?"
	dsn = "cadence:probe@tcp(127.0.0.1:33060)/cadence?transaction_isolation=%27READ-COMMITTED%27&innodb_lock_wait_timeout=1&timeout=5s&readTimeout=5s&writeTimeout=5s"
)

var (
	domain = bytes.Repeat([]byte{1}, 16)
	oldRun = bytes.Repeat([]byte{2}, 16)
	expectedRun = bytes.Repeat([]byte{3}, 16)
)

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

func check(condition bool, message string) {
	if !condition {
		log.Fatal(message)
	}
	fmt.Println(message)
}

func begin(db *sql.DB) *sql.Tx {
	tx := must(db.Begin())
	var found int64
	err := tx.QueryRow("SELECT range_id FROM shards WHERE shard_id=? LOCK IN SHARE MODE", 1).Scan(&found)
	check(err == nil && found == 7, "shared shard fence sees range 7")
	return tx
}

func lock(tx *sql.Tx) ([]byte, error) {
	var run []byte
	err := tx.QueryRow(read, 1, domain, "workflow").Scan(&run)
	return run, err
}

func insert(tx *sql.Tx, run []byte) {
	must(tx.Exec("INSERT INTO current_executions VALUES (?,?,?,?,?,?,?,?,?)",
		1, domain, "workflow", run, "request", 1, 0, 5, 5))
}

func replace(tx *sql.Tx, run []byte) (sql.Result, error) {
	return tx.Exec(write, run, "request", 1, 0, 5, 5, 1, domain, "workflow")
}

func guarded(tx *sql.Tx) int64 {
	result := must(tx.Exec(write+" AND run_id=?", expectedRun, "request", 1, 0, 5, 5,
		1, domain, "workflow", expectedRun))
	return must(result.RowsAffected())
}

func main() {
	db := must(sql.Open("mysql", dsn+"&clientFoundRows=true"))
	defer db.Close()
	var version, isolation string
	var redo, syncBinlog, logBin int
	must(struct{}{}, db.QueryRow(`
		SELECT VERSION(), @@transaction_isolation, @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin
	`).Scan(&version, &isolation, &redo, &syncBinlog, &logBin))
	fmt.Printf("version=%s isolation=%s durability=%d/%d/%d\n", version, isolation, redo, syncBinlog, logBin)
	check(isolation == "READ-COMMITTED" && redo == 1 && syncBinlog == 1 && logBin == 1,
		"READ COMMITTED and stock durability confirmed")
	must(db.Exec("INSERT INTO shards VALUES (1,7,X'00','probe')"))

	// Missing row: the original observation is a miss. The candidate's
	// zero-match read can classify the row after another writer inserts it.
	a := begin(db)
	_, err := lock(a)
	check(errors.Is(err, sql.ErrNoRows), "original locking read reports missing row")
	must(struct{}{}, a.Rollback())
	a = begin(db)
	check(guarded(a) == 0, "guarded UPDATE reports zero on missing row")
	b := begin(db)
	insert(b, oldRun)
	must(struct{}{}, b.Commit())
	check(bytes.Equal(must(lock(a)), oldRun), "fallback reports mismatch after concurrent insertion")
	must(struct{}{}, a.Rollback())

	// Mismatch: the guard-only SELECT keeps the lock. The conditional UPDATE
	// releases it, so a replacement can commit before the fallback read.
	a = begin(db)
	check(bytes.Equal(must(lock(a)), oldRun), "original locking read sees mismatched run")
	b = begin(db)
	_, err = replace(b, expectedRun)
	var dbErr *mysql.MySQLError
	check(errors.As(err, &dbErr) && dbErr.Number == 1205, "competing replacement waits on original row lock")
	must(struct{}{}, b.Rollback())
	must(struct{}{}, a.Rollback())

	a = begin(db)
	check(guarded(a) == 0, "guarded UPDATE reports zero on mismatched run")
	b = begin(db)
	check(bytes.Equal(must(lock(b)), oldRun), "competing writer locks mismatched row before fallback")
	check(must(must(replace(b, expectedRun)).RowsAffected()) == 1, "competing writer replaces current run")
	must(struct{}{}, b.Commit())
	check(bytes.Equal(must(lock(a)), expectedRun), "fallback now sees expected run after zero match")
	must(struct{}{}, a.Rollback())

	a = begin(db)
	check(guarded(a) == 1, "CLIENT_FOUND_ROWS reports one for matched no-op")
	must(struct{}{}, a.Rollback())
	changed := must(sql.Open("mysql", dsn+"&clientFoundRows=false"))
	defer changed.Close()
	a = begin(changed)
	check(guarded(a) == 0, "changed-row counting reports zero for the same no-op")
	must(struct{}{}, a.Rollback())
}
