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


def test_metrics_discovery_targets_all_four_drivers():
    root = Path(__file__).resolve().parents[3] / "deploy" / "spark"
    service, monitor = yaml.safe_load_all((root / "speed/metrics.yaml").read_text())
    assert monitor["spec"]["selector"]["matchLabels"] == service["metadata"]["labels"]
    assert monitor["spec"]["endpoints"][0]["port"] == service["spec"]["ports"][0]["name"]
    for name in ["stream-bronze", "stream-ohlcv", "speed/stream-alerts", "speed/stream-market"]:
        spec = yaml.safe_load((root / f"{name}.yaml").read_text())["spec"]
        assert "--metrics" in spec["arguments"]
        assert spec["driver"]["labels"] == service["spec"]["selector"]
        assert spec["executor"].get("labels", {}) != service["spec"]["selector"]
    ingress, egress = yaml.safe_load_all((root / "speed/metrics-secure.yaml").read_text())
    assert ingress["spec"]["podSelector"]["matchLabels"] == service["spec"]["selector"]
    assert egress["spec"]["egress"][0]["to"][0]["podSelector"] == ingress["spec"]["podSelector"]
