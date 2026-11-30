"""The generated SparkApplication entrypoints (docker/spark/gen_entrypoints.py) must not shadow stdlib modules.

Regression: /opt/cryptopipe/jobs/profile.py shadowed the stdlib `profile` that pyspark imports through cProfile,
so every batch SparkApplication died with "cannot import name 'SparkContext' from partially initialized module".
"""

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

from cryptopipe.jobs import JOBS

ROOT = Path(__file__).resolve().parents[3]


def load_generator():
    spec = importlib.util.spec_from_file_location("gen_entrypoints", ROOT / "docker/spark/gen_entrypoints.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_one_entrypoint_per_job(tmp_path):
    load_generator().main(str(tmp_path))
    assert sorted(p.stem for p in tmp_path.glob("*.py")) == sorted(JOBS)


@pytest.mark.parametrize("job", ["profile", "batch_load_archive"])
def test_entrypoint_imports_pyspark_even_when_named_like_a_stdlib_module(tmp_path, job):
    load_generator().main(str(tmp_path))
    result = subprocess.run(
        [sys.executable, str(tmp_path / f"{job}.py"), "--help"],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=tmp_path,
    )
    assert "circular import" not in result.stderr
    assert result.returncode == 0, result.stderr[-2000:]
