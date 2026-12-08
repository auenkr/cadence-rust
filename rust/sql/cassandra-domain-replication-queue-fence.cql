-- Apply once to the Cadence default keyspace while outbound writers and
-- purgers are stopped. See rust/README.md before enabling the fence.
ALTER TABLE queue ADD domain_replication_watermark bigint STATIC;
