import re
from pathlib import Path

import pytest
import yaml

from cryptopipe.jobs import JOBS


@pytest.mark.parametrize("app", ["stream-alerts", "stream-market"])
def test_speed_manifest_dispatches_registered_job(app):
    root = Path(__file__).resolve().parents[3]
    manifest = yaml.safe_load((root / "deploy" / "spark" / "speed" / f"{app}.yaml").read_text())
    spec = manifest["spec"]
    assert manifest["metadata"]["name"] == app
    assert spec["mainApplicationFile"].endswith("/run_job.py")
    job = spec["arguments"][0]
    assert job == app.replace("-", "_") and JOBS[job][1] == "C"
    for role in ("driver", "executor"):
        assert spec[role]["envFrom"][0]["configMapRef"]["name"] == "crypto-streaming-env"


def test_metrics_discovery_targets_each_driver_once():
    root = Path(__file__).resolve().parents[3] / "deploy" / "spark"
    values = yaml.safe_load((root.parent / "monitoring/values.yaml").read_text())
    jobs = values["prometheus"]["prometheusSpec"]["additionalScrapeConfigs"]
    progress = next(job for job in jobs if job["job_name"] == "cryptopipe-progress")
    app_pattern = next(
        rule["regex"]
        for rule in progress["relabel_configs"]
        if rule["source_labels"] == ["__meta_kubernetes_pod_label_sparkoperator_k8s_io_app_name"]
    )
    service, monitor = yaml.safe_load_all((root / "speed/metrics.yaml").read_text())
    assert monitor["spec"]["selector"]["matchLabels"] == service["metadata"]["labels"]
    assert monitor["spec"]["endpoints"][0]["port"] == service["spec"]["ports"][0]["name"]
    for name in ["stream-bronze", "stream-ohlcv", "speed/stream-alerts", "speed/stream-market"]:
        spec = yaml.safe_load((root / f"{name}.yaml").read_text())["spec"]
        assert "--metrics" in spec["arguments"]
        scraped_by_progress = bool(re.fullmatch(app_pattern, Path(name).name))
        scraped_by_service = spec["driver"].get("labels", {}) == service["spec"]["selector"]
        assert scraped_by_progress != scraped_by_service
        assert spec["executor"].get("labels", {}) != service["spec"]["selector"]
    ingress, egress = yaml.safe_load_all((root / "speed/metrics-secure.yaml").read_text())
    assert ingress["spec"]["podSelector"]["matchLabels"] == service["spec"]["selector"]
    assert egress["spec"]["egress"][0]["to"][0]["podSelector"] == ingress["spec"]["podSelector"]


@pytest.mark.parametrize("name", ["stream-bronze", "stream-ohlcv"])
def test_kafka_readers_inherit_the_producer_format_and_registry(name):
    root = Path(__file__).resolve().parents[3] / "deploy" / "spark"
    spec = yaml.safe_load((root / f"{name}.yaml").read_text())["spec"]
    for role in ("driver", "executor"):
        assert [ref["configMapRef"]["name"] for ref in spec[role]["envFrom"]] == [
            "cryptopipe-env",
            "crypto-streaming-env",
        ]
    overrides = yaml.safe_load((root / "stream-config.yaml").read_text())["data"]
    assert not {"CRYPTO_KAFKA_VALUE_FORMAT", "CRYPTO_SCHEMA_REGISTRY_URL"}.intersection(overrides)
