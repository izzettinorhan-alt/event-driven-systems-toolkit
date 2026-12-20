# Event-Driven Systems Toolkit — Orhan Engineering Labs

**Release candidate 0.1.0-rc.2 — MIT-licensed educational software; publicly available as a pre-release.**

Educational companion to BOOK70 by İzzettin Orhan.
The initial v0.01 experiment used Python 3.12 and the standard library only. This first experiment models duplicate deliveries and commits a durable inbox record and a local inventory change atomically in SQLite. It does NOT simulate all network, Kafka, or RabbitMQ behavior.

## Download the complete release

Use the [RC2 release page](https://github.com/izzettinorhan-alt/event-driven-systems-toolkit/releases/tag/v0.1.0-rc.2) and download `BOOK70_OEL_EVENT_DRIVEN_SYSTEMS_TOOLKIT_v0.1.0_RC2_MIT.zip` before running the examples. This is the complete author-approved archive, including tests, integration probes, schemas, project references, and evidence. The repository root contains core modules and documentation; the attached archive preserves the complete directory structure. Its historical publication-status statements describe the pre-publication build. The source checksums apply to the original archive.

## License and scope

The original source code, tests, fixtures and companion documentation included in this toolkit are provided under the MIT License (see LICENSE). The BOOK70 textbook, its master, cover and EPUB are not included in this grant. External dependencies are not bundled and retain their respective licenses. No trademark rights or affiliation with Apache Kafka or RabbitMQ are asserted.

## Quick start (complete local suite)
Use Python 3.12 and a disposable working directory. Install the pinned schema-validation dependency (the core models are largely standard-library Python):

```sh
python -m venv .venv
# Linux/macOS:
.venv/bin/python -m pip install -r requirements-schema.txt
.venv/bin/python -m unittest discover -s tests -v
# Windows PowerShell (no activation required):
.venv/Scripts/python.exe -m pip install -r requirements-schema.txt
.venv/Scripts/python.exe -m unittest discover -s tests -v
```

For the optional broker tests, read INTEGRATION_TEST_GUIDE.md first. See RELEASE_NOTES.md for the candidate status and limitations. Source is a flat educational module layout; no wheel or pip package is published.

## Historical laboratory notes

Run from this directory after installing the schema requirement:
```sh
python -m unittest discover -s tests -v
```

The tests induce rollback before commit and retry after a successful commit whose acknowledgment is lost. The same event identity with a different payload is rejected. A stable event ID is required across retries. No external side effects are protected by this local transaction.

Initial plan (historical v0.01 record): deterministic delivery failures, Kafka adapter, RabbitMQ adapter, outbox relay, schema compatibility checks, dead-letter redrive, telemetry. Actual broker integration and production pinning are pending. This is not production software. MIT licensing was initially proposed and approved by the author on 2026-12-20; see LICENSE. No public release at the time of the initial experiment.

## Laboratory 2 (v0.02)
The contracts module demonstrates a deliberately narrow v1 JSON command/event contract, duplicate-property rejection, positive integer validation, composite identity and separation of event decoding from command dispatch. The supplied trusted-source value is a test input, not authentication. The Chapter 1 inbox has not yet been integrated with the composite identity; use globally unique IDs for that isolated experiment. No real broker or network security integration is claimed.

## Laboratories 3–4 (v0.03)
The topologies module contrasts a work queue, fanout to independent subscription queues, and one retained in-memory log. The workflow module distinguishes pending, overdue observations, and authoritative terminal outcomes. Neither module is persistent nor a real broker, HTTP service, or authentication implementation. See materials/PROJECT01_REFERENCE.md for the integrated project design reference and rubric.

## Laboratories 5–7 (v0.04)
delivery.py is a deterministic failure-window model, not a broker. scoped_inbox.py demonstrates a real SQLite transaction with a composite identity and stable success/rejection outcome, including independent concurrent connections and actual child-process exit tests. The apply_message adapter connects the educational Chapter 2 contract to the inbox. It does not authenticate or authorize remote callers, perform real message settlement, publish the outcome, or guarantee power-loss/replicated recovery. The original Chapter 1 inbox is preserved.

## Laboratories 8–9 (v0.05)
ordering.py models bounded pending dense business revisions and a bounded dense synthetic completion window. The gate selects work; it does not commit business effects or persist progress. Its dense IDs are not Kafka offsets. flow.py models bounded outstanding count and payload bytes, in-flight credit, and a simplified interval backlog calculation. It is neither thread-safe nor persistent and omits real network/storage/runtime overhead. See materials/PROJECT02_REFERENCE.md for the second integrated project design and rubric.

## Laboratories 10–11 (v0.06)
rabbit_routing.py demonstrates restricted direct, fanout and topic route sets. publisher_state.py demonstrates one outstanding mandatory publish and correlation by attempt ID. Neither is an AMQP implementation. The separate integration/rabbitmq_probe.py requires Pika 1.3.2 and a disposable loopback RabbitMQ broker. Use the installation and run commands in Chapter 11; capture real versions and outputs. This execution environment lacks Pika and RabbitMQ, so the integration remains OPEN. Local tests use the standard library only.

## Laboratories 12–13 (v0.07)
consumer_credit.py models finite per-consumer credit, channel-epoch identity and checking committed delivery references before single or batch acknowledgments. It is not thread-safe and does not issue AMQP operations. The caller supplies the commit evidence and must choose unique channel epochs. quorum_budget.py calculates static majority feasibility and correlated failure-domain sets, not consensus or replication. integration/consumer_quorum_probe.py is an opt-in loopback test of quorum declaration, mandatory confirmed publication, individual requeue/redelivery and settlement; Pika is missing in the current execution environment. Real push-consumer credit and replicated failure testing remain OPEN. See materials/PROJECT03_REFERENCE.md.

## Laboratories 14–15 (v0.08)
partition_log.py models a retained in-memory offset sequence and a deliberately non-Kafka SHA-256 modulo partitioning function. producer_contract.py models fixed conventional ISR (ELR excluded) and acknowledgment eligibility, not actual durability, retries or broker responses. integration/kafka_probe.py requires confluent-kafka==2.13.0 and a disposable Kafka loopback endpoint. It creates, reads and deletes a unique RF=1 topic; cannot verify failover, actual retry suppression, group balancing or replication. The actual attempt failed on missing client import. Local tests remain standard-library-only.

## Laboratories 16–17 (v0.09)
sparse_progress.py models one partition's complete ordered fetch evidence, sparse offsets, finite outstanding capacity and local assignment epochs. Caller must supply trustworthy positions, unique epochs and committed completion evidence; model is not thread-safe, a broker adapter or external fencing. atomic_projection.py uses actual SQLite transactions to coordinate a derived record and local checkpoint; tested rollback, reopen and stale checkpoint across connections. This protects source coordinates, not business duplicates spanning coordinates or external effects. integration/kafka_transaction_probe.py is a separate disposable Kafka RF=1 read-committed visibility probe with the pinned client; actual attempt failed at missing dependency. Group offsets in transactions, rebalances, fencing and replication not exercised against Kafka.

## Laboratories 18–19 (v0.10)
compacted_view.py models idealized finite single-partition compaction, tombstones, stale-view risk and constant-rate catch-up; it is not a Kafka cleaner or capacity benchmark. schema_evolution.py defines a restricted StockReserved v1/v2 adapter and validates original JSON Schema Draft 2020-12 documents using actual jsonschema 4.26.0. Install requirements-schema.txt for the complete suite; earlier standard-library-only labs remain independent. The strict v1 reader rejects v2; the v2 reader accepts both fixtures and preserves unknown warehouse. Compatibility is fixture-specific, not an exhaustive schema-registry check or integration. See materials/PROJECT04_REFERENCE.md.

## Laboratories 20–21 (v0.11)
outbox.py uses real SQLite local transactions to couple stock decisions, command identities and pending publication, and a separate receiver transaction to couple inbox and local dispatch. The single-relay callback is an educational stand-in for observed broker acceptance; no real broker, lease, production ordering, authentication or complete payload validation. Exact fixture-byte identity comparison only. event_store.py uses a real conditional append and rehydration transaction; the tests include two concurrent SQLite writer connections. No snapshots, command-deduplication layer, external effects or event-store publication integration. No replicated durability claim.

## Laboratories 22–23 (v0.12)
inventory_projection.py uses real SQLite transactions to maintain a read model and applied-event evidence together, and can rebuild a separate view from the immutable Chapter 21 stream. It scans an entire single stream prefix, not a globally consistent multi-stream migration or real broker subscription. saga.py implements a durable local workflow state machine with outcome identities and next command obligations in the same transaction. Overdue is a recorded observation, not a real timer or rejection. It does not publish commands, authenticate participants or implement actual booking/release. See materials/PROJECT05_REFERENCE.md. The full suite includes actual local database rollback and reopen tests, not distributed transaction evidence.

## Laboratories 24–25 (v0.13)
retry_budget.py is a local capped exponential full-jitter planner with finite attempts and a remaining deadline budget. Caller supplies actual elapsed time, failure classification and replay-safety evidence; not a network timer, durable scheduler or rate limiter. redrive.py uses actual SQLite quarantine/approval/attempt persistence with payload digest checks and a single relay. Callback stands for confirmed acceptance; no broker interaction, authentication, allowlist, rate control or participant effects. Approved bytes and logical identity stay immutable, attempts persist before publication, confirmed marker follows observed acceptance. Actual broker DLX and Kafka quarantine transfer remain OPEN.

## v0.14 observation and tenant-policy laboratories
- `message_observation.py`: bounded stage/outcome measurements, cumulative bucket model, explicit future-timestamp count. No exporter or concurrent instrumentation.
- `tenant_policy.py`: exact principal/tenant/action/resource grants and local SQLite scoped keys; explicit expiry cutoff and hold. Principal authentication is assumed outside this fixture; no production security or erasure guarantee.
- `python -m unittest discover -s tests -v` runs the deterministic local regression; actual broker and external telemetry integration are separate OPEN gates.

## v0.15 migration and transport comparison
- migration_guard.py compares exact logical identities and SHA-256 of bytes, detects contradictory duplicate data, and models local epoch changes. External frontier, quiescence and fence enforcement are NOT verified.
- transport_comparison.py models sequential competing queue deliveries, separate retained-log group progress and an in-memory identity ledger. It is not a broker simulator or benchmark.
- materials/PROJECT06_REFERENCE.md contains migration rehearsal assessment and actual integration evidence requirements.

## v0.16 capstone
Run Chapter 30's example in the toolkit directory. fulfillment_capstone.py integrates the existing local source outbox and receiver inbox through a separate persistent SQLite delivery store. The three files retain state across connection reopens. It supports accepted/rejected reservations, lost confirmation and interrupted consumer progress, local quarantine and one replay per eligible case, outcome summary and identity reconciliation. It assumes serial trusted coordination; no authenticated HTTP API, network broker, concurrent delivery lease, external shipment, or distributed guarantees. Local replay limit is per case, not a global retry budget. See materials/CAPSTONE_REFERENCE.md and evidence/CAPSTONE_RUN_LOG.txt.
