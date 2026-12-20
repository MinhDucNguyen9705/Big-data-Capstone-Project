from pathlib import Path

import yaml

from cryptopipe import contracts
from cryptopipe.config import Settings

ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy" / "schema-registry"


def _docs():
    return list(yaml.safe_load_all((DEPLOY / "registry.yaml").read_text()))


def test_manifests_wire_registry_to_kafka_and_contracts():
    kust = yaml.safe_load((DEPLOY / "kustomization.yaml").read_text())
    assert kust["namespace"] == "kafka" and kust["resources"] == ["registry.yaml"]
    by_kind = {d["kind"]: d for d in _docs()}
    assert set(by_kind) == {"KafkaTopic", "Service", "Deployment"}
    topic = by_kind["KafkaTopic"]
    assert topic["metadata"]["labels"]["strimzi.io/cluster"] == "crypto"
    assert topic["spec"]["partitions"] == 1 and topic["spec"]["config"]["cleanup.policy"] == "compact"
    container = by_kind["Deployment"]["spec"]["template"]["spec"]["containers"][0]
    env = {e["name"]: e["value"] for e in container["env"]}
    assert env["REGISTRY_RULES_GLOBAL_COMPATIBILITY"] == contracts.AVRO_COMPATIBILITY
    assert env["REGISTRY_KAFKASQL_TOPIC"] == topic["spec"]["topicName"]
    cm = yaml.safe_load((ROOT / "deploy" / "common" / "cryptopipe-env.yaml").read_text())["data"]
    assert env["KAFKA_BOOTSTRAP_SERVERS"] == cm["CRYPTO_KAFKA_BOOTSTRAP"]
    name = by_kind["Service"]["metadata"]["name"]
    port = by_kind["Service"]["spec"]["ports"][0]["port"]
    assert cm["CRYPTO_SCHEMA_REGISTRY_URL"] == f"http://{name}.kafka:{port}/apis/ccompat/v7"
    assert cm["CRYPTO_KAFKA_VALUE_FORMAT"] == "json"  # Avro is opt-in
    Settings(_env_file=None, kafka_value_format="avro", schema_registry_url=cm["CRYPTO_SCHEMA_REGISTRY_URL"])
