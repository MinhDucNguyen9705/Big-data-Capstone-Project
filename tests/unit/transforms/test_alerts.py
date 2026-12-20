import json

import pytest

from cryptopipe.schemas import Alert
from cryptopipe.transforms.alerts import MINUTE, Detector, Rules
from tests.unit.transforms.test_pipeline_transforms import T


def test_close_after_watermark_and_restore_out_of_order_burst():
    def process(reverse):
        detector = Detector("BTC-USDT", Rules())
        ticks = [(T + 100, "binance", "a", 100.0, 11000.0), (T + 200, "coinbase", "b", 106.0, 20000.0)]
        for row in ticks[::reverse]:
            detector.add(*row)
            assert detector.advance(T + 500) == []
            detector = Detector("BTC-USDT", Rules(), json.loads(json.dumps(detector.save())))
        assert detector.next_timeout() == T + MINUTE
        alerts = detector.advance(T + MINUTE)
        assert detector.advance(T + MINUTE) == []
        assert detector.next_timeout() == T + 6 * MINUTE
        assert detector.advance(T + 6 * MINUTE) == []
        assert detector.next_timeout() is None
        return alerts

    alerts = process(1)
    assert alerts == process(-1)
    whale, pump = alerts
    assert whale.type == "whale_trade" and whale.value == 2_120_000 and whale.event_ts == T + 200
    assert whale.details["burst"] == "true" and whale.details["whales"] == "2"
    assert pump.type == "pump_dump" and pump.value == 6
    assert Alert.model_validate_json(whale.to_json()) == whale
    assert whale.alert_id != pump.alert_id


def test_volume_baseline_excludes_current_minute_and_no_stale_prices():
    detector = Detector("ETH-USDT", Rules())
    for i in [4, 0, 3, 1, 2, 5, 6, 14]:
        price = {5: 110.0, 6: 90.0, 14: 180.0}.get(i, 100.0)
        detector.add(T + MINUTE * i, "binance", str(i), price, 3.0 if i == 5 else 1.0)
    spike, up, down = detector.advance(T + MINUTE * 15)
    assert (spike.type, spike.value) == ("volume_spike", 3.0)
    assert up.value == 10 and down.value == pytest.approx(-100 * 20 / 110)
    assert down.details["direction"] == "down"
    assert len(detector.history) == 1
