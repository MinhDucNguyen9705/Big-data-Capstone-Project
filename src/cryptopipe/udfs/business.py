# Owner: B | Task: B1
"""Two business rules on trades, each as a plain Python function (the reference) and as four Spark
implementations that must return exactly the same values:

  python_udf   @udf, row at a time, pickled rows           -> BatchEvalPython in the physical plan
  arrow_udf    the same Python function, useArrow=True      -> ArrowEvalPython
  pandas_udf   vectorised over pandas Series                -> ArrowEvalPython
  native       Spark SQL expressions only (stays in the JVM) -> Project

Rules
* whale_tier(price, qty): size class of one trade by its USD notional (price x qty x quote_to_usd; USDT is taken
  as USD, the same approximation conf/symbols.yaml makes). WHALE_NOTIONAL_USD is the whale threshold C2 can use.
* normalize_symbol(exchange, raw): any exchange spelling (BTCUSDT, btcusdt, BTC-USD, BTC/USDT, XBT-USD, eth_usdc,
  CoinGecko ids such as bitcoin) -> canonical BTC-USDT, or null when the asset is not tracked. First an exact
  lookup in conf/symbols.yaml (key "exchange|NAME"), then a generic BASE+QUOTE parse with stable quotes mapped to
  the canonical USDT quote.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from cryptopipe.symbols import EXCHANGE_KEYS, SymbolMap, load_symbols

# ---------------------------------------------------------------------------------------------------------
# Whale tiers

WHALE_TIERS: tuple[tuple[str, float], ...] = (  # (tier, minimum USD notional), largest first
    ("mega_whale", 1_000_000.0),
    ("whale", 100_000.0),
    ("dolphin", 10_000.0),
    ("fish", 1_000.0),
    ("shrimp", 0.0),
)
WHALE_NOTIONAL_USD = 100_000.0  # a trade is a whale at or above this notional


def whale_tier(price: float | None, qty: float | None, quote_to_usd: float = 1.0) -> str | None:
    """Reference implementation. None for missing or non-positive price/qty."""
    if price is None or qty is None or not price > 0 or not qty > 0:
        return None
    notional = price * qty * quote_to_usd
    for tier, minimum in WHALE_TIERS:
        if notional >= minimum:
            return tier
    return None  # unreachable: the last minimum is 0


def whale_tier_native(price: Column, qty: Column, quote_to_usd: float = 1.0) -> Column:
    notional = price * qty * F.lit(quote_to_usd)
    tier = None
    for name, minimum in WHALE_TIERS:
        cond = notional >= F.lit(minimum)
        tier = F.when(cond, F.lit(name)) if tier is None else tier.when(cond, F.lit(name))
    # Spark orders NaN above every number (NaN > 0 is true), Python and pandas do not: exclude it explicitly.
    valid = price.isNotNull() & qty.isNotNull() & ~F.isnan(price) & ~F.isnan(qty) & (price > 0) & (qty > 0)
    return F.when(valid, tier)


def _whale_tier_series(price: pd.Series, qty: pd.Series, quote_to_usd: float) -> pd.Series:
    p, q = price.astype("float64"), qty.astype("float64")
    notional = p * q * quote_to_usd
    valid = (p > 0) & (q > 0)  # NaN compares False
    tiers = np.select([notional >= m for _, m in WHALE_TIERS], [t for t, _ in WHALE_TIERS], default="")
    out = pd.Series(tiers, index=price.index, dtype=object)
    return out.where(valid, None)


# ---------------------------------------------------------------------------------------------------------
# Symbol normalisation

QUOTE_SUFFIXES = ("USDT", "USDC", "BUSD", "USD")  # stable quotes, all mapped to the canonical USDT quote
CANONICAL_QUOTE = "USDT"
BASE_ALIASES = {"XBT": "BTC"}
_SEPARATORS = r"[-/_ ]"


def _base_pattern(quote: str) -> str:
    """Regex for "<base><quote>" with an alphanumeric base. Each quote is tried in QUOTE_SUFFIXES order and the
    first tracked candidate wins: one regex with alternatives would split BNBUSD as BN + BUSD."""
    return rf"^([A-Z0-9]+){quote}$"


@dataclass(frozen=True)
class SymbolTables:
    """Plain lookup data built once on the driver and shipped inside the UDF closures (no YAML on executors)."""

    direct: dict[str, str]  # "exchange|NAME" (exchange lower case, name upper case) -> canonical
    tracked: frozenset[str]

    @classmethod
    def from_map(cls, smap: SymbolMap | None = None) -> SymbolTables:
        smap = smap or load_symbols()
        direct = {}
        for e in smap.entries:
            for ex in EXCHANGE_KEYS:
                name = getattr(e, ex)
                if name:
                    direct[f"{ex}|{name.upper()}"] = e.canonical
        return cls(direct=direct, tracked=frozenset(smap.canonicals))


def normalize_symbol(exchange: str | None, raw: str | None, tables: SymbolTables) -> str | None:
    """Reference implementation (see the module docstring)."""
    if raw is None:
        return None
    name = raw.strip(" ").upper()
    hit = tables.direct.get(f"{(exchange or '').strip(' ').lower()}|{name}")
    if hit:
        return hit
    compact = re.sub(_SEPARATORS, "", name)
    for quote in QUOTE_SUFFIXES:
        m = re.match(_base_pattern(quote), compact)
        if m:
            candidate = f"{BASE_ALIASES.get(m[1], m[1])}-{CANONICAL_QUOTE}"
            if candidate in tables.tracked:
                return candidate
    return None


def _lit_map(d: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in sorted(d.items()) for x in kv])


def normalize_symbol_native_inline(exchange: Column, raw: Column, tables: SymbolTables) -> Column:
    """The rule as ONE expression. Correct, but slow: `base` and `candidate` sit inside CASE WHEN / COALESCE
    branches, where Spark does not eliminate common subexpressions, so each row runs ~20 regex evaluations.
    Kept for the benchmark (impl `native_inline`); use the staged `native` implementation."""
    name = F.upper(F.trim(raw))
    key = F.concat_ws("|", F.lower(F.trim(F.coalesce(exchange, F.lit("")))), name)
    direct = F.element_at(_lit_map(tables.direct), key)
    compact = F.regexp_replace(name, _SEPARATORS, "")
    aliases = _lit_map(BASE_ALIASES)
    tracked = F.array(*[F.lit(s) for s in sorted(tables.tracked)])
    generic = []
    for quote in QUOTE_SUFFIXES:
        base = F.regexp_extract(compact, _base_pattern(quote), 1)
        candidate = F.concat(F.coalesce(F.element_at(aliases, base), base), F.lit(f"-{CANONICAL_QUOTE}"))
        generic.append(F.when((base != "") & F.array_contains(tracked, candidate), candidate))
    return F.when(raw.isNotNull(), F.coalesce(direct, *generic))


def normalize_symbol_native(df: DataFrame, exchange: str, raw: str, out: str, tables: SymbolTables) -> DataFrame:
    """The rule in native expressions, staged: every intermediate value is its own column (computed once per row;
    Spark keeps non-cheap expressions in separate projections instead of inlining them), and the regex part only
    runs for rows the exact lookup did not resolve."""
    t = "_ns_"
    tracked = F.array(*[F.lit(s) for s in sorted(tables.tracked)])
    s = df.withColumn(f"{t}name", F.upper(F.trim(F.col(raw))))
    key = F.concat_ws("|", F.lower(F.trim(F.coalesce(F.col(exchange), F.lit("")))), F.col(f"{t}name"))
    s = s.withColumn(f"{t}direct", F.element_at(_lit_map(tables.direct), key))
    s = s.withColumn(f"{t}compact", F.when(F.col(f"{t}direct").isNull(), F.regexp_replace(f"{t}name", _SEPARATORS, "")))
    generic = []
    for i, quote in enumerate(QUOTE_SUFFIXES):
        base, cand = f"{t}base{i}", f"{t}cand{i}"
        s = s.withColumn(base, F.regexp_extract(f"{t}compact", _base_pattern(quote), 1))
        alias = F.coalesce(F.element_at(_lit_map(BASE_ALIASES), F.col(base)), F.col(base))
        s = s.withColumn(cand, F.concat(alias, F.lit(f"-{CANONICAL_QUOTE}")))
        generic.append(F.when((F.col(base) != "") & F.array_contains(tracked, F.col(cand)), F.col(cand)))
    s = s.withColumn(out, F.when(F.col(raw).isNotNull(), F.coalesce(F.col(f"{t}direct"), *generic)))
    return s.drop(*[c for c in s.columns if c.startswith(t)])


def _normalize_series(exchange: pd.Series, raw: pd.Series, tables: SymbolTables) -> pd.Series:
    name = raw.str.strip(" ").str.upper()
    key = exchange.fillna("").str.strip(" ").str.lower() + "|" + name
    out = key.map(tables.direct)
    compact = name.str.replace(_SEPARATORS, "", regex=True)
    for quote in QUOTE_SUFFIXES:
        # "string" dtype: an all-NaN extract would otherwise be float64 and refuse the string concatenation
        base = compact.str.extract(_base_pattern(quote))[0].astype("string")
        candidate = base.replace(BASE_ALIASES) + f"-{CANONICAL_QUOTE}"
        out = out.where(out.notna(), candidate.where(candidate.isin(tables.tracked)))
    out = out.astype(object)
    return out.where(out.notna() & raw.notna(), None)


# ---------------------------------------------------------------------------------------------------------
# Implementations. Column builders for the UDF variants; DataFrame transforms (`with_*`) for every variant,
# because the fast native symbol normalisation needs intermediate columns.

IMPLEMENTATIONS = ("python_udf", "arrow_udf", "pandas_udf", "native")


def whale_tier_column(impl: str, price: Column, qty: Column, quote_to_usd: float = 1.0) -> Column:
    if impl == "native":
        return whale_tier_native(price, qty, quote_to_usd)
    if impl in ("python_udf", "arrow_udf"):

        def fn(p, q):
            return whale_tier(p, q, quote_to_usd)

        return F.udf(fn, StringType(), useArrow=impl == "arrow_udf")(price, qty)
    if impl == "pandas_udf":

        @F.pandas_udf(StringType())
        def tier_pd(p: pd.Series, q: pd.Series) -> pd.Series:
            return _whale_tier_series(p, q, quote_to_usd)

        return tier_pd(price, qty)
    raise ValueError(f"unknown implementation {impl!r}; one of {IMPLEMENTATIONS}")


def normalize_symbol_column(impl: str, exchange: Column, raw: Column, tables: SymbolTables | None = None) -> Column:
    """Single-column variants: python_udf, arrow_udf, pandas_udf, native_inline (the staged `native` is a
    DataFrame transform: use with_normalized_symbol)."""
    tables = tables or SymbolTables.from_map()
    if impl == "native_inline":
        return normalize_symbol_native_inline(exchange, raw, tables)
    if impl in ("python_udf", "arrow_udf"):

        def fn(ex, r):
            return normalize_symbol(ex, r, tables)

        return F.udf(fn, StringType(), useArrow=impl == "arrow_udf")(exchange, raw)
    if impl == "pandas_udf":

        @F.pandas_udf(StringType())
        def norm_pd(ex: pd.Series, r: pd.Series) -> pd.Series:
            return _normalize_series(ex, r, tables)

        return norm_pd(exchange, raw)
    raise ValueError(f"unknown implementation {impl!r}; one of {(*IMPLEMENTATIONS, 'native_inline')}")


def with_whale_tier(
    df: DataFrame, impl: str = "native", price: str = "price", qty: str = "qty", out: str = "whale_tier",
    quote_to_usd: float = 1.0,
) -> DataFrame:  # fmt: skip
    return df.withColumn(out, whale_tier_column(impl, F.col(price), F.col(qty), quote_to_usd))


def with_normalized_symbol(
    df: DataFrame, impl: str = "native", exchange: str = "exchange", raw: str = "raw_symbol",
    out: str = "symbol_norm", tables: SymbolTables | None = None,
) -> DataFrame:  # fmt: skip
    tables = tables or SymbolTables.from_map()
    if impl == "native":
        return normalize_symbol_native(df, exchange, raw, out, tables)
    return df.withColumn(out, normalize_symbol_column(impl, F.col(exchange), F.col(raw), tables))


@dataclass(frozen=True)
class Rule:
    inputs: tuple[str, ...]  # columns the benchmark input must have
    impls: tuple[str, ...]  # implementations to benchmark; "native" is the reference for mismatches
    apply: Callable[[DataFrame, str, str], DataFrame]  # (df, impl, out column) -> df with `out` added


RULES: dict[str, Rule] = {
    "whale_tier": Rule(("price", "qty"), IMPLEMENTATIONS, lambda df, impl, out: with_whale_tier(df, impl, out=out)),
    "normalize_symbol": Rule(
        ("exchange", "raw_symbol"),
        (*IMPLEMENTATIONS, "native_inline"),
        lambda df, impl, out: with_normalized_symbol(df, impl, out=out),
    ),
}
