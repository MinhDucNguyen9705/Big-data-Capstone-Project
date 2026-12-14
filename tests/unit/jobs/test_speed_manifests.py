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
