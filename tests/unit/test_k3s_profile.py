# Owner: A | Task: T7. PROFILE=k3s (3-host K3s cluster): CPU request filter, overlays, profile wiring (no cluster).
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
K3S = ROOT / "deploy" / "k3s"
SPARK = ROOT / "deploy" / "spark"


def _transform(obj, *args, **env):
    out = subprocess.run(
        [sys.executable, str(K3S / "spark_requests.py"), *args],
        input=json.dumps(obj), capture_output=True, text=True, check=True, env={"PATH": "/usr/bin:/bin", **env},
    )  # fmt: skip
    return json.loads(out.stdout)


def _bash(script: str, **env) -> subprocess.CompletedProcess:
    cmd = f". deploy/scripts/lib.sh >/dev/null; {script}"
    return subprocess.run(["bash", "-c", cmd], cwd=ROOT, env={"PATH": "/usr/bin:/bin", **env},
                          capture_output=True, text=True)  # fmt: skip


@pytest.mark.parametrize("path", ["stream-bronze.yaml", "batch-silver.yaml", "speed/stream-market.yaml"])
def test_requests_are_lowered_and_task_slots_kept(path):
    manifest = yaml.safe_load((SPARK / path).read_text())
    out = _transform(manifest)
    spec = out["spec"]["template"] if out["kind"] == "ScheduledSparkApplication" else out["spec"]
    before = manifest["spec"]["template"] if manifest["kind"] == "ScheduledSparkApplication" else manifest["spec"]
    for role in ("driver", "executor"):
        assert spec[role]["coreRequest"] == "500m"
        assert spec[role].get("cores") == before[role].get("cores")  # one task slot per executor, as on kind
        assert "coreLimit" not in spec[role] or spec[role]["coreLimit"] == before[role].get("coreLimit")
    assert spec["sparkConf"] == before["sparkConf"]


def test_request_can_be_set_and_manifest_values_win():
    app = {"kind": "SparkApplication", "spec": {"driver": {"coreRequest": "2"}, "executor": {}}}
    out = _transform(app, K3S_CORE_REQUEST="250m")
    assert out["spec"]["driver"]["coreRequest"] == "2"
    assert out["spec"]["executor"]["coreRequest"] == "250m"
    assert _transform(app, "--request", "750m")["spec"]["executor"]["coreRequest"] == "750m"


PLACED = [
    ("stream-ohlcv.yaml", "crypto-k3s-2"),
    ("speed/stream-market.yaml", "crypto-k3s-3"),
    ("speed/stream-alerts.yaml", "crypto-k3s-3"),
]


@pytest.mark.parametrize(("path", "node"), PLACED)
def test_default_executor_placement(path, node):
    out = _transform(yaml.safe_load((SPARK / path).read_text()))
    assert out["spec"]["executor"]["nodeSelector"] == {"kubernetes.io/hostname": node}
    assert "nodeSelector" not in out["spec"].get("driver", {})  # drivers stay where the scheduler puts them


@pytest.mark.parametrize("path", ["stream-bronze.yaml", "batch-gold.yaml"])
def test_other_jobs_are_not_placed(path):
    out = _transform(yaml.safe_load((SPARK / path).read_text()))
    spec = out["spec"]["template"] if out["kind"] == "ScheduledSparkApplication" else out["spec"]
    assert "nodeSelector" not in spec["executor"]


def test_executor_hosts_can_be_set_or_turned_off_and_manifest_wins():
    app = {"kind": "SparkApplication", "metadata": {"name": "a"}, "spec": {"executor": {}}}
    out = _transform(app, K3S_EXECUTOR_HOSTS="a=n1,b=n2")
    assert out["spec"]["executor"]["nodeSelector"] == {"kubernetes.io/hostname": "n1"}
    out = _transform(app, "--executor-hosts", "a=n3")
    assert out["spec"]["executor"]["nodeSelector"]["kubernetes.io/hostname"] == "n3"
    ohlcv = yaml.safe_load((SPARK / "stream-ohlcv.yaml").read_text())
    assert "nodeSelector" not in _transform(ohlcv, K3S_EXECUTOR_HOSTS="")["spec"]["executor"]
    ohlcv["spec"]["executor"]["nodeSelector"] = {"pool": "x"}
    assert _transform(ohlcv)["spec"]["executor"]["nodeSelector"] == {"pool": "x"}


def test_bad_executor_hosts_fail():
    out = subprocess.run([sys.executable, str(K3S / "spark_requests.py"), "--executor-hosts", "stream-ohlcv"],
                         input="{}", capture_output=True, text=True)  # fmt: skip
    assert out.returncode != 0 and "not <app>=<node>" in out.stderr


def test_batch_gold_executor_has_one_task_slot():
    spec = yaml.safe_load((SPARK / "batch-gold.yaml").read_text())["spec"]["template"]["executor"]
    assert (spec["cores"], str(spec["coreLimit"]), spec["memoryOverhead"]) == (1, "1", "4g")


STREAMS = ["stream-ohlcv.yaml", "stream-bronze.yaml", "speed/stream-market.yaml", "speed/stream-alerts.yaml"]


@pytest.mark.parametrize("path", STREAMS)
def test_stream_drivers_cap_the_ui_history(path):
    # A micro-batch every few seconds grows the driver's UI store; with the defaults (1,000 SQL executions) the
    # stream-ohlcv driver reached its memory limit every 1-2 h (T12).
    conf = yaml.safe_load((SPARK / path).read_text())["spec"]["sparkConf"]
    for key in ("spark.sql.ui.retainedExecutions", "spark.ui.retainedJobs", "spark.ui.retainedStages"):
        assert int(conf[key]) <= 100


def test_stream_ohlcv_driver_has_headroom():
    driver = yaml.safe_load((SPARK / "stream-ohlcv.yaml").read_text())["spec"]["driver"]
    assert (driver["memory"], driver["memoryOverhead"]) == ("1g", "1g")


def test_lists_other_kinds_and_server_fields():
    live = {"kind": "SparkApplication", "metadata": {"name": "x", "resourceVersion": "7", "uid": "u"},
            "spec": {}, "status": {"state": "RUNNING"}}  # fmt: skip
    cm = {"kind": "ConfigMap", "metadata": {"name": "c", "resourceVersion": "9"}, "data": {"a": "b"}}
    out = _transform({"kind": "List", "items": [live, cm]})
    assert out["items"][0]["spec"]["executor"]["coreRequest"] == "500m"
    assert "resourceVersion" not in out["items"][0]["metadata"] and "status" not in out["items"][0]
    assert out["items"][1] == cm  # untouched, including its server fields


def test_lib_accepts_k3s_and_switches_context_only_for_it():
    assert _bash('echo "$KCTX"; k3s_profile && echo yes', PROFILE="k3s").stdout.split() == ["k3s-crypto", "yes"]
    assert _bash('echo "$KCTX"; k3s_profile || echo no').stdout.split() == ["kind-crypto", "no"]  # default unchanged
    assert _bash('echo "$KCTX"', PROFILE="local-ha").stdout.strip() == "kind-crypto"
    assert _bash("true", PROFILE="nope").returncode != 0


def test_topics_render_with_three_replicas_for_k3s():
    out = subprocess.run(
        [sys.executable, "deploy/kafka/gen_topics.py", "--profile", "k3s", "-o", "-"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    )  # fmt: skip
    topics = [d for d in yaml.safe_load_all(out.stdout) if d]
    assert topics and all(t["spec"]["replicas"] == 3 for t in topics)


def _patches(overlay: str) -> list:
    kust = yaml.safe_load((ROOT / "deploy" / overlay / "overlays" / "k3s" / "kustomization.yaml").read_text())
    return [(p["target"], yaml.safe_load(p["patch"])) for p in kust["patches"]]


def test_overlays_require_one_broker_and_one_datanode_per_host():
    kafka = _patches("kafka")
    anti = [ops for target, ops in kafka if target == {"kind": "KafkaNodePool"}][0][0]["value"]
    term = anti["pod"]["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][0]
    assert term["topologyKey"] == "kubernetes.io/hostname"
    brokers = [ops for target, ops in kafka if target.get("kind") == "Kafka"][0][0]["value"]
    assert [b["advertisedPort"] for b in brokers] == [b["nodePort"] for b in brokers] == [30093, 30094, 30095]
    hdfs = _patches("hdfs")[0][1][0]["value"]
    assert hdfs["requiredDuringSchedulingIgnoredDuringExecution"][0]["topologyKey"] == "kubernetes.io/hostname"


@pytest.mark.skipif(shutil.which("kubectl") is None, reason="kubectl (kustomize) not installed")
@pytest.mark.parametrize(("overlay", "kind", "expected"), [("kafka", "KafkaNodePool", 3), ("hdfs", "StatefulSet", 3)])
def test_overlays_build(overlay, kind, expected):
    out = subprocess.run(["kubectl", "kustomize", f"deploy/{overlay}/overlays/k3s"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout  # fmt: skip
    docs = [d for d in yaml.safe_load_all(out) if d]
    if overlay == "kafka":
        assert sum(d["spec"]["replicas"] for d in docs if d["kind"] == kind) == expected  # dual 1 + brokers 2
    else:
        dn = next(d for d in docs if d["kind"] == kind and d["metadata"]["name"] == "hdfs-datanode")
        assert dn["spec"]["replicas"] == expected


def test_secure_is_refused_with_k3s():
    text = (ROOT / "deploy" / "scripts" / "deploy-all.sh").read_text()
    assert 'k3s_profile && [[ "${SECURE:-}" == 1 ]]' in text
