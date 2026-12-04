#!/usr/bin/env python3
"""Add the SECURE=1 client wiring to workload manifests (owner A, A5). Used by deploy-all.sh:

    kubectl apply --dry-run=client -o json -f deploy/spark/stream-bronze.yaml \\
      | python3 deploy/security/secure_workload.py --kafka-user stream-bronze --hadoop-user stream \\
      | kubectl apply -f -

Reads one object or a List as JSON on stdin (a file rendered with --dry-run=client, or `kubectl get -o json` of a
live object) and writes JSON with, for every container (Deployment, StatefulSet, Job, CronJob) or Spark driver and
executor (SparkApplication, ScheduledSparkApplication):

  * env CRYPTO_KAFKA_BOOTSTRAP=...:9093, SECURITY_PROTOCOL=SASL_SSL, SASL_MECHANISM=SCRAM-SHA-512,
    SASL_USERNAME=<user>, SASL_PASSWORD from Secret kafka-user-<user>, SSL_CA_LOCATION=/etc/kafka-ca/ca.crt
    (`env` wins over `envFrom`, so the shared ConfigMaps stay as they are)
  * the cluster CA (Secret kafka-cluster-ca) mounted read-only at /etc/kafka-ca
  * other kinds (ConfigMap, ServiceAccount, RBAC, ...) pass through unchanged
  * optional: HADOOP_USER_NAME + SPARK_USER (HDFS permissions), Cassandra credentials from Secret cassandra-<role>

The manifests in the repo are not changed: PLAINTEXT stays the default, SECURE=1 is a deploy-time layer.
Standard library only (runs with the system python3).
"""

from __future__ import annotations

import argparse
import json
import sys

KAFKA_BOOTSTRAP = "crypto-kafka-bootstrap.kafka:9093"
CA_DIR = "/etc/kafka-ca"
CA_VOLUME = "kafka-ca"
WORKLOAD_KINDS = (
    "Deployment", "StatefulSet", "DaemonSet", "Job", "ReplicaSet", "CronJob",
    "SparkApplication", "ScheduledSparkApplication",
)  # fmt: skip
SERVER_FIELDS = ("resourceVersion", "uid", "creationTimestamp", "generation", "managedFields", "selfLink")


def env_vars(args: argparse.Namespace, kafka_user: str | None) -> list[dict]:
    env: list[dict] = []
    if kafka_user:
        secret = f"kafka-user-{kafka_user}"
        env += [
            {"name": "CRYPTO_KAFKA_BOOTSTRAP", "value": KAFKA_BOOTSTRAP},
            {"name": "CRYPTO_KAFKA_SECURITY_PROTOCOL", "value": "SASL_SSL"},
            {"name": "CRYPTO_KAFKA_SASL_MECHANISM", "value": "SCRAM-SHA-512"},
            {"name": "CRYPTO_KAFKA_SASL_USERNAME", "value": kafka_user},
            {
                "name": "CRYPTO_KAFKA_SASL_PASSWORD",
                "valueFrom": {"secretKeyRef": {"name": secret, "key": "password"}},
            },
            {"name": "CRYPTO_KAFKA_SSL_CA_LOCATION", "value": f"{CA_DIR}/ca.crt"},
        ]
    if args.hadoop_user:
        # Spark acts on HDFS as SPARK_USER, not HADOOP_USER_NAME: spark-submit (in the operator pod) sets
        # SPARK_USER=<its own user> on the driver, and the executors inherit the driver's user. Our env entries are
        # appended after Spark's, and the last duplicate wins.
        env += [
            {"name": "HADOOP_USER_NAME", "value": args.hadoop_user},
            {"name": "SPARK_USER", "value": args.hadoop_user},
        ]
    if args.cassandra_role:
        secret = f"cassandra-{args.cassandra_role}"
        env += [
            {"name": "CRYPTO_CASSANDRA_USERNAME", "valueFrom": {"secretKeyRef": {"name": secret, "key": "username"}}},
            {"name": "CRYPTO_CASSANDRA_PASSWORD", "valueFrom": {"secretKeyRef": {"name": secret, "key": "password"}}},
        ]
    return env


def merge_env(holder: dict, env: list[dict]) -> None:
    names = {e["name"] for e in env}
    holder["env"] = [e for e in holder.get("env", []) if e["name"] not in names] + env


def add_ca(volumes_holder: dict, mount_holders: list[dict]) -> None:
    vols = [v for v in volumes_holder.get("volumes", []) if v.get("name") != CA_VOLUME]
    volumes_holder["volumes"] = [*vols, {"name": CA_VOLUME, "secret": {"secretName": "kafka-cluster-ca"}}]
    for holder in mount_holders:
        mounts = [m for m in holder.get("volumeMounts", []) if m.get("name") != CA_VOLUME]
        holder["volumeMounts"] = [*mounts, {"name": CA_VOLUME, "mountPath": CA_DIR, "readOnly": True}]


def pod_spec(obj: dict) -> dict | None:
    kind, spec = obj.get("kind"), obj.get("spec", {})
    if kind in ("Deployment", "StatefulSet", "DaemonSet", "Job", "ReplicaSet"):
        return spec["template"]["spec"]
    if kind == "CronJob":
        return spec["jobTemplate"]["spec"]["template"]["spec"]
    return None


def secure(obj: dict, args: argparse.Namespace) -> dict:
    kind, name = obj.get("kind"), obj.get("metadata", {}).get("name", "")
    if kind not in WORKLOAD_KINDS:
        return obj  # ConfigMaps, ServiceAccounts, RBAC, Services...: unchanged
    kafka_user = args.map.get(name, args.kafka_user)
    env = env_vars(args, kafka_user)
    if kind in ("SparkApplication", "ScheduledSparkApplication"):
        app = obj["spec"]["template"] if kind == "ScheduledSparkApplication" else obj["spec"]
        roles = [app.setdefault("driver", {}), app.setdefault("executor", {})]
        for role in roles:
            merge_env(role, env)
        if kafka_user:
            add_ca(app, roles)
    elif (spec := pod_spec(obj)) is not None:
        containers = spec.get("containers", []) + spec.get("initContainers", [])
        for container in containers:
            merge_env(container, env)
        if kafka_user:
            add_ca(spec, containers)
    # Re-applying a live object: drop server-owned fields so `kubectl apply` treats it as a desired state.
    meta = obj.get("metadata", {})
    for field in SERVER_FIELDS:
        meta.pop(field, None)
    meta.get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
    obj.pop("status", None)
    return obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--kafka-user", help="KafkaUser name (Secret kafka-user-<name> in the workload namespace)")
    parser.add_argument(
        "--map",
        default="",
        help="per-object KafkaUser, e.g. coinbase-producer=coinbase-producer,coingecko-poller=pollers",
    )
    parser.add_argument("--hadoop-user", help="HADOOP_USER_NAME for HDFS permissions (e.g. stream, batch)")
    parser.add_argument("--cassandra-role", help="Cassandra role (Secret cassandra-<role>: username, password)")
    args = parser.parse_args(argv)
    args.map = dict(pair.split("=", 1) for pair in args.map.split(",") if pair)
    doc = json.load(sys.stdin)
    items = doc["items"] if doc.get("kind") == "List" else [doc]
    out = [secure(item, args) for item in items]
    json.dump({"apiVersion": "v1", "kind": "List", "items": out} if doc.get("kind") == "List" else out[0], sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
