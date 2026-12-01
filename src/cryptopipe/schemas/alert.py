"""`Alert`: value of topic `alerts` and rows of Cassandra `alerts` (CONTRACT, see cryptopipe.contracts)."""

from __future__ import annotations

from typing import Literal, get_args

from cryptopipe.schemas.common import SCHEMA_VERSION, CanonicalSymbol, ContractModel, EpochMs

# Contract v2: the only alert types (C2 produces them, E shows them). Meaning of `value` / `threshold` per type:
#   whale_trade:  notional (USD) of one trade            vs the whale threshold
#   volume_spike: 1m volume / its rolling mean (ratio)    vs the spike ratio
#   pump_dump:    price change in % over the detection window (signed) vs the absolute % threshold
AlertType = Literal["whale_trade", "volume_spike", "pump_dump"]
ALERT_TYPES: tuple[str, ...] = get_args(AlertType)


class Alert(ContractModel):
    """A detection from the speed layer (C2), e.g. a whale trade or a volume spike. Kafka key: symbol."""

    alert_id: str  # deterministic (e.g. hash of type+symbol+window) so replays upsert, not duplicate
    symbol: CanonicalSymbol
    type: AlertType
    severity: Literal["info", "warning", "critical"]
    value: float  # the measured value that triggered the alert
    threshold: float
    event_ts: EpochMs  # event time of the triggering data
    details: dict[str, str] = {}
    schema_version: int = SCHEMA_VERSION
