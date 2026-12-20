from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = Path(__file__).resolve().parents[3] / "src/cryptopipe/serving/app.py"


def test_fixture_app_renders_every_tab_and_exchange_switch(monkeypatch):
    monkeypatch.setenv("SERVING_MODE", "fixtures")
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert len(app.tabs) == 6
    assert any("synthetic" in w.value for w in app.warning)
    assert any("cutover example" in item.label for item in app.expander)
    app.sidebar.selectbox[1].select("coinbase").run()
    assert not app.exception


def test_live_failure_is_visible_and_never_shows_synthetic_fallback(monkeypatch, tmp_path):
    monkeypatch.setenv("SERVING_MODE", "live")
    monkeypatch.setenv("SERVING_SNAPSHOT_ROOT", str(tmp_path / "missing"))
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert app.error
    assert not app.tabs
    assert not any("DEMO" in w.value for w in app.warning)
