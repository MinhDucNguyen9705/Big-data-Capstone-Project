import json

import pandas as pd
import pytest

from cryptopipe.serving.data import load_fixtures, load_snapshots


def test_published_generation_and_missing_table_are_explicit(tmp_path):
    generation = tmp_path / "generation1"
    generation.mkdir()
    (generation / "correlations.json").write_text(
        json.dumps(
            {
                "rows": [
                    {"date": "2025-09-30", "symbol_a": "BTC-USDT", "symbol_b": "ETH-USDT", "corr": 0.9, "n_obs": 100}
                ]
            }
        )
    )
    manifest = {
        "built_at": "2025-10-01T00:00:00Z",
        "tables": {"correlations": {"available": True, "file": "generation1/correlations.json", "truncated": True}},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    tables, metadata = load_snapshots(str(tmp_path))
    assert tables["correlations"].iloc[0]["corr"] == 0.9
    assert tables["ml_predictions"].empty
    assert metadata["tables"]["correlations"]["truncated"]
    manifest["tables"]["correlations"]["file"] = "../other.json"
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="relative"):
        load_snapshots(str(tmp_path))


def test_fixture_statistics_are_labelled_and_match_gold_returns(fixtures_dir):
    tables, metadata = load_fixtures(str(fixtures_dir / "gold"))
    assert metadata["mode"] == "fixtures"
    assert not tables["alerts"].empty
    frame = tables["indicators_1h"]
    latest = frame[frame["date"] == frame["date"].max()]
    expected = latest.groupby("symbol").log_return.mean().sort_index()
    actual = tables["return_distribution"].set_index("symbol")["mean"].sort_index()
    pd.testing.assert_series_equal(actual, expected, check_names=False, atol=1e-9, rtol=1e-6)
    corr = tables["correlations"]
    # The demo must not claim 717 observations from a 72-hour fixture series.
    assert corr.n_obs.max() <= frame.ts.nunique()


def test_live_queries_are_partition_bounded_and_session_closes(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import Mock

    import cassandra.cluster

    from cryptopipe.serving.data import read_realtime

    session = Mock()
    session.prepare.side_effect = lambda statement: statement
    session.execute.return_value = []
    cluster = Mock()
    cluster.connect.return_value = session
    monkeypatch.setattr(cassandra.cluster, "Cluster", Mock(return_value=cluster))
    settings = SimpleNamespace(
        cassandra_keyspace="crypto", cassandra_username="", cassandra_password="", cassandra_host_list=["unused"]
    )
    read_realtime(
        "BTC-USDT", datetime(2025, 9, 30, 23, 59, tzinfo=UTC), datetime(2025, 10, 1, 0, 1, tzinfo=UTC), settings
    )
    assert len(session.execute.call_args_list) == 6  # two days * two partitioned tables + two boards
    for call in session.prepare.call_args_list:
        assert "LIMIT" in call.args[0]
        assert "ALLOW FILTERING" not in call.args[0]
    session.shutdown.assert_called_once()
    cluster.shutdown.assert_called_once()
    with pytest.raises(ValueError, match="at most"):
        read_realtime("BTC-USDT", datetime(2025, 9, 1, tzinfo=UTC), datetime(2025, 10, 1, tzinfo=UTC), settings)
