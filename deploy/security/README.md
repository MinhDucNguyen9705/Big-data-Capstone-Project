# deploy/security/

Opt-in security layer (owner **A**, task A5). Without it the cluster stays PLAINTEXT, as before; with it:

```bash
make deploy SECURE=1 WITH_JOBS=1     # switch the running cluster to the secure layer (and keep it)
make smoke                           # unchanged command: the scripts detect the secure cluster
bash deploy/security/check.sh        # the A5 tests below, PASS/FAIL per line
```

`SECURE` unset means "follow the cluster": once Kafka runs with ACLs, a plain `make deploy` keeps every client on
TLS + SCRAM, so it can't put PLAINTEXT clients back by accident. `SECURE=0` forces the PLAINTEXT manifests.

| Piece | Where | What |
|---|---|---|
| Kafka TLS + SCRAM-SHA-512, ACLs | `deploy/kafka/components/security/` (overlays `<profile>-secure`) | one listener `tls` :9093 (TLS + SCRAM); the PLAINTEXT :9092 and NodePort listeners are removed; `authorization: simple` |
| One KafkaUser per component | `deploy/kafka/components/security/users.yaml` | producers write `raw.*` / `dlq.ingest`, pollers `ref.*`, streams read their topics with their own group prefix, `stream-ohlcv` writes `alerts`, `batch` reads `ref.*`, `serving` reads `alerts`, `platform-tools` for the scripts |
| Credentials to clients | `deploy/scripts/sync-kafka-secrets.sh`, `secure_workload.py` | user Secrets + cluster CA copied to `ingest`/`spark`/`serving`; at deploy time each workload gets `CRYPTO_KAFKA_*` env (password via `secretKeyRef`) and the CA mounted at `/etc/kafka-ca`. The manifests in the repo stay PLAINTEXT |
| Client options | `cryptopipe.config.Settings.kafka_client_config()`, `spark_kafka_options()`, `spark_cassandra_conf()` | the only place that maps settings to librdkafka / Spark Kafka / Cassandra connector options |
| NetworkPolicies | `networkpolicies/` | default deny (ingress + egress) per namespace + the needed flows; kindnet enforces them |
| RBAC | (checks in `check.sh`) | only Spark drivers can create pods/services/configmaps, only in `spark`; ingest pods mount no API token |
| Cassandra auth | `cassandra-auth.sh` + the optional Secret in `deploy/cassandra/statefulset.yaml` | PasswordAuthenticator + CassandraAuthorizer; roles `admin`, `writer` (MODIFY+SELECT `crypto`: streams, batch views), `reader` (SELECT: serving, Grafana); default `cassandra` login disabled |
| HDFS permissions | `hdfs-permissions-job.yaml`, core-site static groups | simple auth (no Kerberos: a KDC is out of scope), per-component `HADOOP_USER_NAME`: `stream` owns bronze stream tables + checkpoints, `batch` silver/gold/warehouse; sticky shared folders, all readable |
| Audit log | `deploy/kind/audit-policy.yaml` (+ `cluster*.yaml`) | Metadata for Secrets/ConfigMaps (no bodies), RequestResponse for RBAC, none for noisy reads. Applies when a cluster is **created**: `docker exec crypto-control-plane tail /var/log/kubernetes/audit.log` |

Notes:
* **Tools against a secure Kafka:** `kafka_cli` and `kafka_boot` (`deploy/scripts/lib.sh`) authenticate as
  `platform-tools`; `KAFKA_CLI_USER=<user>` runs as another user, `none` without credentials. From the laptop,
  use `kubectl -n kafka port-forward` plus SASL_SSL settings; the NodePort listener is gone in this profile.
* **Turning it off again** (tested on the VM, 2026-12-02), in this order:
  1. `bash deploy/security/networkpolicies/apply.sh --delete`
  2. `kubectl -n storage exec hdfs-namenode-0 -c namenode -- hdfs dfs -chown -R spark:spark /lake /user/spark /spark-events`
     (PLAINTEXT jobs write as `spark`; `batch`/`stream`-owned folders would refuse them; `/user/spark` is D's
     current warehouse path, so forgetting it fails batch-silver's `insertInto`)
  3. `kubectl -n storage delete secret cassandra-admin && kubectl -n storage delete pod cassandra-0` (back to
     AllowAllAuthenticator; the roles stay in `system_auth`, unused)
  4. `make deploy SECURE=0 WITH_JOBS=1` (Kafka listeners, clients and Grafana back to PLAINTEXT)
  5. `kubectl delete -f deploy/kafka/components/security/users.yaml` (KafkaUsers can't reconcile without
     authorization; a later SECURE=1 deploy recreates them with new passwords)
* **Grafana:** with SECURE=1, `deploy/monitoring/install.sh` adds `monitoring-values-secure.yaml` (Cassandra
  datasource as `reader`, password from Secret `monitoring/cassandra-reader`).
