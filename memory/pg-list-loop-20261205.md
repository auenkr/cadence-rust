# pg-list-loop (2026-12-04/05)
Hypothesized root cause (not reproduced locally; no Postgres on host): Postgres `time_col` in
visibility_reader.rs used `(EXTRACT(EPOCH FROM col)::numeric * 1000000)::bigint`. On PG < 14 EXTRACT
returns double precision, so micros can be off by 1us. The page token then carries a start_time != the row's
real start_time; query `start_time <= max AND (run_id > X OR start_time < max)` re-selects the same row, token
never advances, CLI `list --more` loops forever. Rust paging logic (list_executions, token rule, SQL templates,
placeholder order) matched Go line by line.
Fix: exact integer math `EXTRACT(EPOCH FROM date_trunc('second',col))::bigint*1000000 + EXTRACT(MICROSECONDS FROM col)::bigint % 1000000`.
Unit test postgres_time_col_is_exact_integer_math. e2e workflow: CLI rc logged to /tmp/cli-rc.log, `::warning::` on non-zero, non-zero rcs printed on wait_for FAIL.
CI (head: see git log): rust-ci persistence 47379088695 success; full workspace 47379106508 success;
docker-dropin-e2e postgres/rust 47379112384 success, 47379119300 success; mysql/rust 47379126863 success.
Caveat: hang was intermittent, so 2 green runs is evidence, not proof.
