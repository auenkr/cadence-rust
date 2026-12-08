This is the build source from the crates.io `rdkafka-sys` 4.11.1+2.16.0 release
(SHA256 `88df612f0d688c1fe3a7926af3a5efbf53b9dc9f95843bb9acdeda0e9a868616`).
Cadence adds `ssl.server.name` in `librdkafka/src/rdkafka_conf.{c,h}` and uses
it for SNI and identity verification in `librdkafka/src/rdkafka_ssl.c`.
This implements the Go Cadence TLS server name setting without changing broker
addresses. Upstream documentation and standalone librdkafka examples, tests,
and platform packaging are omitted.
