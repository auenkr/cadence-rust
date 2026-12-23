# Upgrading a local Cadence Rust cluster

This guide covers the [Compose demo](../compose.yaml) on Linux x86-64.
The server container runs Rust Frontend, Matching, History and the system
Worker. Application workers run separately. Keep the application SDK,
domain, task list and transport unchanged during the server upgrade so
you can test compatibility.

## Before switching images

1. Save the current Compose file and the output of `docker compose images`.
   Record the running image digest. A moving tag alone cannot identify the
   old server for rollback.
2. Record the domain, workflow ID and run ID of a completed workflow and
   a workflow that can remain open through a restart. Save their histories.
   Use the run ID as well as the workflow ID to distinguish retries and
   continued executions.
3. Pause new requests and stop application workers after their current work
   drains. Stop the server with `docker compose stop cadence`. Leave MySQL
   running for a logical backup, or stop it cleanly before a cold volume
   snapshot. Back up workflow and visibility data together and verify the
   backup in isolation. Keep the previous configuration with the backup.

Never use `docker compose down -v` during an upgrade. It deletes the
demo database. Keep the project name and volume mapping unchanged.

## Switch and verify

Change only the server image reference to the versioned digest from the
[release](https://github.com/auenkr/cadence-rust/releases). Run these
commands from the directory containing the Compose file.

```sh
docker compose pull cadence
docker compose up -d --wait --wait-timeout 300
docker compose ps -a
docker compose exec -T cadence cadence --address cadence:7833 --transport grpc --domain demo domain describe
```

Require `Status: REGISTERED` in the response. The CLI exit code alone can
miss a failed RPC. Do not register a missing domain during verification.
A missing domain can indicate the wrong database or volume.

Use the saved IDs to read the original history. Substitute the original
domain for `demo` if necessary.

```sh
docker compose exec -T cadence cadence --address cadence:7833 --transport grpc --domain demo \
  workflow show --workflow_id "$WORKFLOW_ID" --run_id "$RUN_ID"
```

Check that the completed run still has its original completion event.
Restart the application worker, advance the open run, and confirm a new
decision completes on that same run. Start a fresh SDK workflow and
verify its result before resuming traffic. If startup or recovery fails,
save `docker compose logs --tail 200 mysql cadence` before replacing the
containers. Redact credentials and workflow data before sharing logs.

## Rollback and limits

Keep writes paused during verification. If rollback is necessary, stop
the candidate and restore the previous configuration and matching backup
in isolation. Verify the saved histories there before switching clients
back. Restoring a snapshot discards later writes. Reconcile any new
workflow starts, signals and external activity effects before resuming.
Rolling back a server image by itself does not undo database changes.

- For archival domains, use positive retention. On both Go and Rust,
  immediate deletion can remove state before visibility archival runs.
  Jitter alone does not guarantee a delay. Verify visibility queries and
  history retrieval separately.
- The demo uses loopback ports, development credentials and unencrypted
  RPC. Do not expose it as a production deployment.
- Cassandra replication queue cleanup has separate
  [writer fencing requirements](../rust/README.md#cassandra-domain-replication-queue-cleanup).
  The Compose steps above do not perform that migration.
