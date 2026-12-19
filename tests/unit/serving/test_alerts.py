import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]


def test_alerts_are_selected_by_prometheus_and_grafana_has_loki():
    values = yaml.safe_load((ROOT / "deploy/monitoring/values.yaml").read_text())
    rules = yaml.safe_load((ROOT / "deploy/monitoring/alerts.yaml").read_text())
    selector = values["prometheus"]["prometheusSpec"]["ruleSelector"]["matchLabels"]
    assert all(rules["metadata"]["labels"][key] == value for key, value in selector.items())
    assert values["alertmanager"]["enabled"]
    assert any(d["uid"] == "loki" for d in values["grafana"]["additionalDataSources"])


def test_alert_expressions_and_sustained_backlog_fire(tmp_path):
    promtool = shutil.which("promtool")
    if promtool is None:
        pytest.skip("promtool is supplied by serving CI")
    groups = yaml.safe_load((ROOT / "deploy/monitoring/alerts.yaml").read_text())["spec"]
    rules = tmp_path / "rules.yaml"
    rules.write_text(yaml.safe_dump(groups))
    subprocess.run([promtool, "check", "rules", str(rules)], check=True, capture_output=True, text=True)
    case = {
        "rule_files": [str(rules)],
        "evaluation_interval": "30s",
        "tests": [
            {
                "interval": "30s",
                "input_series": [
                    {"series": 'crypto_stream_offset_lag{query="stream_ohlcv_dedupe"}', "values": "100001+0x20"},
                    {
                        "series": 'crypto_stream_last_input_timestamp_seconds{query="stream_ohlcv_quarantine"}',
                        "values": "0+0x20",
                    },
                    {
                        "series": 'crypto_stream_last_input_timestamp_seconds{query="stream_ohlcv_dedupe"}',
                        "values": "0+0x20",
                    },
                ],
                "promql_expr_test": [
                    {
                        "expr": 'ALERTS{alertname="CryptoNoInput",alertstate="firing"}',
                        "eval_time": "7m",
                        "exp_samples": [
                            {
                                "labels": '{__name__="ALERTS",alertname="CryptoNoInput",alertstate="firing",'
                                'query="stream_ohlcv_dedupe",severity="warning"}',
                                "value": 1,
                            }
                        ],
                    },
                    {
                        "expr": 'ALERTS{alertname="CryptoStreamLagHigh",alertstate="firing"}',
                        "eval_time": "7m",
                        "exp_samples": [
                            {
                                "labels": '{__name__="ALERTS",alertname="CryptoStreamLagHigh",'
                                'alertstate="firing",query="stream_ohlcv_dedupe",severity="warning"}',
                                "value": 1,
                            }
                        ],
                    },
                ],
            }
        ],
    }
    testfile = tmp_path / "alert.test.yaml"
    testfile.write_text(yaml.safe_dump(case))
    subprocess.run([promtool, "test", "rules", str(testfile)], check=True, capture_output=True, text=True)
