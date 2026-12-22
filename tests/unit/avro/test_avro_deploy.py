# Owner: A | Task: T5. Opt-in Avro switch: the scripts name real workloads, the default stays JSON.
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
REGISTRY = ROOT / "deploy" / "schema-registry"


def _names(path: Path, kind: str) -> set[str]:
    return {d["metadata"]["name"] for d in yaml.safe_load_all(path.read_text()) if d and d["kind"] == kind}


def _default(script: str, var: str) -> list[str]:
    return re.search(rf'{var}="\$\{{{var}:-([^}}]+)\}}"', script).group(1).split()


def test_enable_and_disable_name_the_same_existing_workloads():
    enable, disable = (REGISTRY / "enable-avro.sh").read_text(), (REGISTRY / "disable-avro.sh").read_text()
    streams, producers = _default(enable, "AVRO_STREAMS"), _default(enable, "AVRO_PRODUCERS")
    assert (_default(disable, "AVRO_STREAMS"), _default(disable, "AVRO_PRODUCERS")) == (streams, producers)
    apps = {n for f in (ROOT / "deploy/spark").glob("stream-*.yaml") for n in _names(f, "SparkApplication")}
    assert set(streams) <= apps  # the readers of raw.trades / raw.klines
    assert set(producers) <= _names(ROOT / "deploy/ingest/producers.yaml", "Deployment")
    # consumers switch before producers (enable), producers before consumers (disable)
    assert enable.index("for app in $AVRO_STREAMS") < enable.index("for deploy in $AVRO_PRODUCERS")
    assert disable.index("for deploy in $AVRO_PRODUCERS") < disable.index("for app in $AVRO_STREAMS")


def test_register_job_runs_the_cli_with_the_cluster_registry_url():
    (job,) = yaml.safe_load_all((REGISTRY / "register-job.yaml").read_text())
    container = job["spec"]["template"]["spec"]["containers"][0]
    assert container["args"] == ["schemas", "register"]
    assert container["envFrom"][0]["configMapRef"]["name"] == "cryptopipe-env"
    env = yaml.safe_load((ROOT / "deploy/common/cryptopipe-env.yaml").read_text())["data"]
    assert env["CRYPTO_KAFKA_VALUE_FORMAT"] == "json"  # the shared default stays JSON
    assert env["CRYPTO_SCHEMA_REGISTRY_URL"].startswith("http://schema-registry.kafka:8080/")


def test_deploy_runs_avro_only_with_the_flag():
    deploy = (ROOT / "deploy/scripts/deploy-all.sh").read_text()
    line = next(x for x in deploy.splitlines() if "enable-avro.sh" in x and not x.lstrip().startswith("#"))
    assert 'if [[ "${WITH_AVRO:-0}" == 1 ]]' in line
