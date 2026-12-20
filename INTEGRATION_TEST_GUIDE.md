# Optional real broker integration (not validated in the cloud)
These probes are separate from the local tests. Run only against a dedicated disposable loopback lab that you control; never use a production or shared broker. Start and verify the broker yourself first. Unique lab resources may be created and deleted; the transaction probe needs a transaction-capable single-node lab configuration. Do not expose credentials in logs. Real Kafka and RabbitMQ tests remain OPEN.

From the toolkit directory, install the corresponding pinned requirement using the Python environment selected in README:
```sh
python -m pip install -r integration/requirements-rabbitmq.txt
python integration/rabbitmq_probe.py
python integration/consumer_quorum_probe.py
python -m pip install -r integration/requirements-kafka.txt
python integration/kafka_probe.py
python integration/kafka_transaction_probe.py
```
With a Windows PowerShell venv, replace each python with .venv/Scripts/python.exe. Default endpoints are local RabbitMQ at 127.0.0.1:5672 and local Kafka at 127.0.0.1:9092. Override BOOK70_AMQP_URL and BOOK70_KAFKA_BOOTSTRAP only with disposable loopback lab endpoints. Keep Python assertions enabled (do not use -O). Run each command separately and record exit code and stdout/stderr, client and broker versions, and any cleanup failures.

| Probe | Expected checked behavior (not a claimed result) |
|---|---|
| rabbitmq_probe.py | Routing, mandatory publication, confirmations, unroutable handling |
| consumer_quorum_probe.py | Quorum queue declaration, confirm, nack/requeue and ack |
| kafka_probe.py | Same-key publication and explicit offset read |
| kafka_transaction_probe.py | Aborted record skipped; committed record visible |

These focused tests do not verify replicated failover, security, throughput, group-offset transactions, production retention, or a distributed capstone. A connection/import failure is not a pass. The actual local SQLite/test suite result is recorded separately.
