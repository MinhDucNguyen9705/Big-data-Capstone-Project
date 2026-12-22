# Owner: A | Task: T1. Opt-in autoscaling manifests and the apply-time dynamic allocation layer (no cluster needed).
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SCALING = ROOT / "deploy" / "scaling"
SPARK = ROOT / "deploy" / "spark"


def _transform(obj, *args):
    out = subprocess.run(
        [sys.executable, str(SCALING / "dynamic_allocation.py"), *args],
        input=json.dumps(obj), capture_output=True, text=True, check=True,
    )  # fmt: skip
    return json.loads(out.stdout)


@pytest.mark.parametrize("name", ["batch-silver.yaml", "batch-gold.yaml"])
def test_dynamic_allocation_patches_scheduled_template(name):
    manifest = yaml.safe_load((SPARK / name).read_text())
    original = json.loads(json.dumps(manifest))
    out = _transform(manifest, "--min", "1", "--max", "4")
    template = out["spec"]["template"]
    conf = template["sparkConf"]
    assert conf["spark.dynamicAllocation.enabled"] == "true"
    assert conf["spark.dynamicAllocation.shuffleTracking.enabled"] == "true"  # no external shuffle service on k8s
    assert (conf["spark.dynamicAllocation.minExecutors"], conf["spark.dynamicAllocation.maxExecutors"]) == ("1", "4")
    timeouts = {"spark.dynamicAllocation.executorIdleTimeout", "spark.dynamicAllocation.schedulerBacklogTimeout"}
    assert timeouts <= set(conf)
    assert template["executor"]["instances"] == 1
    # everything that was there before is kept
    for key, value in original["spec"]["template"]["sparkConf"].items():
        assert conf[key] == value
    assert out["spec"]["schedule"] == original["spec"]["schedule"]


def test_dynamic_allocation_handles_lists_and_leaves_other_kinds_alone():
    app = {"kind": "SparkApplication", "spec": {"executor": {"instances": 3}}}
    cm = {"kind": "ConfigMap", "data": {"a": "b"}}
    out = _transform({"kind": "List", "items": [app, cm]}, "--min", "2", "--max", "2")
    assert out["items"][0]["spec"]["executor"]["instances"] == 2
    assert out["items"][0]["spec"]["sparkConf"]["spark.dynamicAllocation.maxExecutors"] == "2"
    assert out["items"][1] == cm


def test_dynamic_allocation_drops_server_fields():
    # what `kubectl apply --dry-run=client -o json` returns for an object that already exists
    live = {
        "kind": "ScheduledSparkApplication",
        "metadata": {"name": "batch-silver", "resourceVersion": "42", "uid": "u", "generation": 3,
                     "annotations": {"kubectl.kubernetes.io/last-applied-configuration": "{}", "keep": "me"}},
        "spec": {"template": {"executor": {}}},
        "status": {"lastRun": "x"},
    }  # fmt: skip
    out = _transform(live)
    assert out["metadata"] == {"name": "batch-silver", "annotations": {"keep": "me"}}
    assert "status" not in out


def test_dynamic_allocation_rejects_inverted_bounds():
    with pytest.raises(subprocess.CalledProcessError):
        _transform({"kind": "List", "items": []}, "--min", "3", "--max", "2")


def _bash(script: str, **env) -> str:
    cmd = f". deploy/scripts/lib.sh >/dev/null; {script}"
    return subprocess.run(["bash", "-c", cmd], cwd=ROOT, env={"PATH": "/usr/bin:/bin", **env},
                          capture_output=True, text=True).stdout.strip()  # fmt: skip


def test_lib_applies_dynamic_allocation_only_with_the_flag():
    check = "for f in batch-silver.yaml batch-gold.yaml batch-ml.yaml; do dynamic_allocation_job $f && echo $f; done"
    assert _bash(check) == ""  # default: make deploy behaves as before
    assert _bash(check, WITH_SCALING="1").split() == ["batch-silver.yaml", "batch-gold.yaml"]
    caps = "for f in batch-silver.yaml batch-gold.yaml; do dynamic_allocation_max $f; done"
    assert _bash(caps, WITH_SCALING="1").split() == ["4", "2"]  # gold executors need 7 GB each
    assert _bash(caps, WITH_SCALING="1", DA_MAX_EXECUTORS="3").split() == ["3", "2"]


def test_serving_hpa_targets_the_app_with_a_cpu_request():
    hpa = yaml.safe_load((SCALING / "serving-hpa.yaml").read_text())
    app = next(
        d for d in yaml.safe_load_all((ROOT / "deploy/serving/app.yaml").read_text()) if d["kind"] == "Deployment"
    )
    assert hpa["spec"]["scaleTargetRef"]["name"] == app["metadata"]["name"]
    assert (hpa["spec"]["minReplicas"], hpa["spec"]["maxReplicas"]) == (1, 4)
    (metric,) = hpa["spec"]["metrics"]
    assert metric["resource"]["name"] == "cpu" and metric["resource"]["target"]["averageUtilization"] == 60
    # utilization is relative to the request: without one the HPA reports <unknown>
    assert app["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["cpu"]


def test_metrics_server_runs_insecure_tls_for_kind():
    values = yaml.safe_load((SCALING / "metrics-server-values.yaml").read_text())
    assert "--kubelet-insecure-tls" in values["args"]


def test_stream_load_template_renders_to_a_valid_app(tmp_path):
    text = (SCALING / "stream-load.yaml").read_text()
    tokens = set(re.findall(r"__[A-Z_]+__", text))
    script = (SCALING / "stream-load.sh").read_text()
    assert all(f"s/{t}/" in script for t in tokens), "stream-load.sh must fill every token"
    rendered = (
        text.replace("__NAME__", "stream-load-e2").replace("__EXECUTORS__", "2").replace("__PARTITIONS__", '"6", "12"')
        .replace("__SPEEDS__", '"10", "50", "100"').replace("__MAX_OFFSETS__", "100000").replace("__SHUFFLE__", "12")
        .replace("__EXTRA_ARGS__", ', "--prefill"').replace("__MINUTES__", "30").replace("__DATE__", "2025-09-01")
    )  # fmt: skip
    app = yaml.safe_load(rendered)
    spec = app["spec"]
    assert spec["executor"]["instances"] == 2
    args = spec["arguments"]
    assert args[0] == "stream_load"
    assert args[args.index("--partitions") + 1 : args.index("--speeds")] == ["6", "12"]
    assert all(isinstance(a, str) for a in args)  # Spark arguments must be strings
    assert args[-1] == "--prefill"
    assert spec["driver"]["volumeMounts"][0]["mountPath"] == "/opt/load"


def test_stream_load_accepts_speeds(tmp_path):
    from cryptopipe.jobs import stream_load

    with pytest.raises(SystemExit):  # negative speed is rejected before Spark starts
        stream_load.main(["--csv", str(tmp_path), "--speeds", "-1"])
