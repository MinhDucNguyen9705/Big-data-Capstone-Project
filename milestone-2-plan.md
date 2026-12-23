# Final Milestone Plan: Finish the Whole Project

Updated 2026-11-30 from the checkpoint wrap-up notes (`project-context-2026-11-30.md`) and the repo `MinhDucNguyen9705/Big-data-Capstone-Project`. This milestone finishes the system: every Spark requirement, the platform work, the experiments and the demo. The report is written separately later.

**How it works:** the work is divided by member, not by week. Each member works through their own list at their own pace. Each list is in **start order**, and section 5 shows what each member needs from others and what to use until it exists, so nobody waits.

**Status (2026-12-23):** every item of this plan is built and merged into `main`, and the course requirements are
measured on the team VM: see the status table in `docs/architecture.md` section 7, `results/final-checklist.txt`
(requirement → code → evidence) and `results/final-report.txt`. The contract summary referred to below as
`docs/contracts.md` lives in `docs/architecture.md` section 6.

**E implementation checkpoint (2026-12-20, branch `e/milestone-serving`):** E1 statistics and scheduled job,
E2 UTC serving merge/Grafana panels, E3 fixture/live Streamlit app and Kubernetes image/manifests, and E4
metrics/rules/Loki/Alloy are implemented with local tests. E5's VM rehearsal/evidence commands are in
`docs/deployment.md` (E section). A must deploy and verify the real cluster, capture screenshots/video and
approve the final demo before tagging `v1.0`. C's alerts/top-movers and B/D upstream outputs remain their owners'
dependencies; synthetic fixtures are not completion evidence for those producers.

---

## 1. Starting point

**Working on the cluster:** producers (Binance, Coinbase, CoinGecko, Fear & Greed) as Deployments/CronJobs → Kafka (0 DLQ, 0 delivery errors) → `stream_bronze` (HDFS) and `stream_ohlcv` (Cassandra) → Grafana. `make smoke` all PASS, live-data gates PASS, `crypto demo local` works.

**Data in HDFS:**

| Table | Contents | Status |
|---|---|---|
| `bronze/archive_trades` | 10 symbols × 30 days (2025-09-01..30), 364.6 M rows, 3.1 GB | ✅ |
| `bronze/archive_klines` | 731 days, 10.5 M rows | ✅ |
| `silver/klines` | 731 days, 10.5 M rows | ✅ usable now for indicators, ML and statistics |
| `silver/trades` | empty | ❌ `batch_silver` too slow on the laptop |
| profile / `docs/data.md` §4 | not run / placeholder | ❌ |

**Problems carried over:**
1. **The laptop cannot run the full stack** (11.5 GB for Docker/WSL2). It is stable only with the Strimzi operators, Spark History Server and kube-state-metrics scaled to 0. Each PySpark streaming app asks for about 3.5 GiB because of the 0.4 memory overhead factor.
2. **`silver/trades` is empty**: `batch_silver` parses the bronze JSON again for every count, and the `unknown_fields` rule parses it a second time (about 140k rows/s on 4 cores). This blocks everything that needs trade-level silver data.
3. **The day 5–7 fixes are not committed** (critical `gen_entrypoints.py` fix for the `profile` module shadowing, its regression test, `deploy/ingest/`, control-plane tolerations).
4. The hourly `batch-silver` schedule is suspended; no clean-cluster rehearsal or screenshots; Grafana consumer-lag panel empty because Spark does not commit offsets to Kafka groups.

**Spark requirement coverage now → target:**

| Requirement | Now | Finished by |
|---|---|---|
| 1. Complex aggregations | 🟡 | D (gold indicators, pivot, pandas UDF aggregation) |
| 2. Advanced transformations | 🟡 | D (multi-stage gold chain), B (business UDFs + benchmark) |
| 3. Joins | 🔴 | D (broadcast, sort-merge, multi-join, skew) |
| 4. Performance | 🟡 | D (silver fix + measured experiments), A (Hive Metastore for CBO) |
| 5. Streaming | 🟡 | C (complete mode, stateful alerts, exactly-once drill, late data) |
| 6. Advanced analytics | 🔴 | B (MLlib, GraphFrames), E (statistics, time series) |

---

## 2. Before anyone branches (A, then the whole team)

1. **A commits the day 5–7 fixes** on a branch `a/checkpoint-fixes`, opens a PR, merges it, and tags that commit `v0.1-checkpoint` (cheap, and it marks what was shown). Everyone rebases on it before starting Part B work, because the entrypoint fix affects every batch job.
2. **Contracts v2 (whole team, about 1 hour).** One PR to `contracts.py`, `docs/contracts.md` and `cql/schema.cql`, reviewed by all:

| New contract | Producer → consumers |
|---|---|
| `gold/indicators_1m`, `gold/indicators_1h` (symbol, ts, close, returns, SMA/EMA, RSI, Bollinger bands, volatility, VWAP), built from `silver/klines` | D → B (ML), E (stats, Streamlit) |
| `gold/spread_1m` (symbol, minute, binance price, coinbase price, spread bps), built from live bronze | D → B (graph), E |
| `gold/correlations` (date, symbol_a, symbol_b, corr) | E → B (correlation graph), Streamlit |
| `gold/ml_predictions`, `gold/coin_clusters` | B → E |
| `gold/graph_pagerank`, `gold/arbitrage_cycles` | B → E |
| Cassandra `indicators_1h`, `top_movers`, `predictions` (+ existing `alerts`, `daily_stats`) | D, C, B → E |
| `Alert.type` values (`whale_trade`, `volume_spike`, `pump_dump`) | C → E |
| Avro schema location and registry URL env var | B → C, D |

Until a producer's real output exists, consumers build against small fixture files that match the contract (in `tests/fixtures/`).

---

## 3. Where work runs

**Update 2026-12-01: only A has access to the VM.** Members B–E develop and test on their own devices (local Spark, the fixtures in `tests/fixtures/`, and their own slice of the stack if their machine allows). A is the integrator for the VM: when a member's PR is merged, A deploys it there and runs the cluster jobs. For tasks that need numbers from the VM (D1 full silver build, D4, C3, C4 load test, A6), the member puts the exact commands and what to record in the PR description; A runs them and shares the outputs and screenshots back. If that queue gets long, give the member VM access for the measurement session only (OS Login on the GCP project).

Most Part B work is code plus unit tests on local Spark and fixtures, which fits the laptop. Anything that produces **numbers for the report** runs in the bigger environment (A1), so all measurements come from one consistent setup.

| Fine on a laptop (one slice of the stack at a time) | Needs the bigger environment |
|---|---|
| D: silver fix (on a few days), gold from `silver/klines`, join code on a subset | D: performance experiments with numbers, full `silver/trades` build if the laptop is still too slow |
| B: UDFs, GraphFrames, MLlib on local Spark; Avro with Kafka + producers only | C: exactly-once drill and load tests under real load |
| C: output modes, stateful alerts, late data with the fixture file stream or one stream at a time | A: failure drills, security on the full stack |
| E: statistics, Streamlit against Cassandra, alert rules | Final end-to-end demo with every Part B component |
| A: Hive Metastore, RBAC, NetworkPolicies, TLS/ACL configs | |

---

## 4. Tasks per member (in start order; stars = difficulty; totals roughly equal)

### A: Platform (Duc) · total ★16

| # | Task | ★ |
|---|---|---|
| A0 | ✅ **Checkpoint fixes committed** to `main` (7af8af3, 2026-11-30). Optional: tag it `v0.1-checkpoint` | ★ |
| A1 | ✅ **Done 2026-11-30: project moved to a Google Cloud VM, no memory errors.** Remaining: give every member access (OS Login / SSH key), restore the paused helpers, stop the VM when idle. Original spec: **Bigger environment (decide and set up; A owns the decision).** Recommended: **one cloud VM running kind**, about 8 vCPU / 32 GB (GCP e2-standard-8 or Azure D8s_v5, about US$0.25–0.40/h, paid from student credit), in a **non-US region** (Binance blocks US IPs). Same scripts as the laptop; access by SSH port-forward; re-download the archive there with `make data-download`. Restore the paused helpers (Strimzi operators, History Server, kube-state-metrics) on it. Budget alert; stop the VM when not in use. Fallback: a teammate's 32 GB machine. **Deadline: ready before anyone starts measurement work** (D4, C3, A5), so the team should set a date for it at the contracts meeting. | ★★★ |
| A2 | *(Now optional, since the VM has enough memory.)* **Laptop slices and memory tuning**: `make deploy SLICE=ingest\|speed\|batch\|serving` that scales the unneeded parts to 0, so each member can run their slice on an 11.5 GB laptop; lower the streaming apps' memory (`spark.kubernetes.memoryOverheadFactor` 0.1–0.2 or explicit `memoryOverhead`, set in the SparkApplication YAMLs together with C); document both in `deploy/README.md` | ★★ |
| A3 | **Hive Metastore** (Postgres + metastore service) in `storage`; Spark image with `spark.sql.catalogImplementation=hive`, so `silver.trades_bucketed` persists and `ANALYZE TABLE` works | ★★ |
| A4 | **Batch orchestration**: `ScheduledSparkApplication`s for silver → gold → stats → ML | ★ |
| A5 | **Security**: Strimzi TLS + SCRAM-SHA-512, a `KafkaUser` per component with ACLs, credentials as Secrets (env var names via a contract PR); NetworkPolicies (default deny + needed flows); Cassandra auth; HDFS permissions per user; K8s audit logging | ★★★★ |
| A6 | **Failure drills** with timings, in the bigger environment: kill a broker under load, a DataNode, the NameNode pod, a Cassandra node (with E), a streaming driver (with C); HDFS snapshot + restore of `/lake/silver`. Include the laptop memory crisis (nodes NotReady, NameNode unreachable) as a real incident. | ★★★ |

Managed Kubernetes (GKE/AKS) with a container registry and 3× replication is now **optional** (section 6): the VM covers the scaling and fault-tolerance experiments.

### B: Ingestion → analytics (MLlib, GraphFrames) · total ★16

| # | Task | ★ |
|---|---|---|
| B1 | **Business UDFs**: whale classification by notional, cross-exchange symbol normalization; benchmark Python UDF vs `pandas_udf` vs native expressions. Develop on a few days of bronze trades; run the final benchmark on `silver/trades` once D1 is done | ★★ |
| B2 | **MLlib** (can start now: uses `gold/indicators_1h`, which comes from the existing `silver/klines`): features from indicators + Fear & Greed; `GBTClassifier` predicting next-hour direction with a time-based split and `CrossValidator`; AUC/accuracy vs a naive baseline; KMeans clustering of coins; model to HDFS; predictions to `gold/ml_predictions` and Cassandra | ★★★★ |
| B3 | **GraphFrames**: assets as nodes, trading pairs as edges with rates per exchange; triangular arbitrage via motif finding; PageRank; connected components on the correlation graph (corr > 0.8, from E's `gold/correlations`) → `gold/graph_*` | ★★★★ |
| B4 | **Avro + Schema Registry** (Apicurio): schema version 2, BACKWARD compatibility, producers and C's parsers migrated, old-consumer test. Runs on the laptop with Kafka + producers only (`SLICE=ingest`) | ★★★★ |
| B5 | **Circuit breaker + 429 handling** for CoinGecko and REST backfill, with metrics | ★★ |

### C: Speed layer · total ★16

| # | Task | ★ |
|---|---|---|
| C1 | **More output modes**: complete-mode top-movers leaderboard (→ Cassandra `top_movers`), sliding 5-minute volatility, append-mode 1-minute bars to HDFS gold. Develop with the fixture file stream, one stream at a time on the laptop | ★★★ |
| C2 | **Stateful detection** with `applyInPandasWithState`: whale bursts, volume spikes, pump-and-dump per symbol with a state timeout → `alerts` topic + Cassandra `alerts`; report state size over time | ★★★★★ |
| C3 | **Exactly-once drill** (bigger environment): `tests/integration/test_exactly_once.py` kills the driver mid-batch, restarts, compares Kafka offsets, HDFS rows and Cassandra rows; late-data measurement for watermark 10 s / 30 s / 2 min (dropped rows vs state size vs latency). Include the driver restarts seen during the laptop memory crisis | ★★★★ |
| C4 | **Data quality, lag metric and load test**: per-batch validation stats (rejects by reason) to Prometheus; a **streaming lag metric** from `StreamingQueryProgress` (latest Kafka offset minus processed offset) exported for E's Grafana panel, since Spark does not commit consumer-group offsets; replayer load test at 10×/50×/100× in the bigger environment (throughput vs partitions and executors) | ★★★★ |

### D: Batch layer and data · total ★15

| # | Task | ★ |
|---|---|---|
| D1 | 🟡 Code updated: parse the bronze JSON once into a map and derive `unknown_fields` from it; date-range support and cached silver output already exist. Full checkpoint build, rows/s comparison, schedule run and profile numbers remain. **Fix `batch_silver` and build `silver/trades`** (first, it unblocks others): parse the bronze JSON **once**, validate on the parsed columns, compute `unknown_fields` without a second parse (from the parsed map, or only on a sample), drop the raw JSON column, then `persist` before the counts and writes; process a date range per run; measure rows/s before and after. Build `silver/trades` (on the laptop if fast enough, otherwise in the bigger environment), re-enable the hourly `batch-silver` schedule, run `profile`, fill `docs/data.md` §4. Keep the before/after numbers for the report | ★★★★ |
| D2 | 🟡 Code added: indicator job for 1m/1h tables with realized-volatility Pandas UDF, percentiles, pivot/unpivot, and optional Cassandra write; output still needs a Spark run and review. **Gold indicators** (can start in parallel with D1, from `silver/klines`): SMA/EMA, RSI, Bollinger bands, log returns, rolling volatility with window functions; `percentile_approx`; grouped-aggregate `pandas_udf` for realized volatility; pivot closes per symbol and unpivot back; `indicators_1h` batch view to Cassandra | ★★★ |
| D3 | 🟡 Code added: broadcast metadata, Binance/Coinbase minute sort-merge spread, optional Fear & Greed join, and BTC/ETH AQE skew versus salting plans; execution on real inputs remains. **Joins**: broadcast (trades × CoinGecko metadata), sort-merge (Binance × Coinbase per symbol-minute from live bronze → `gold/spread_1m`), multi-join with Fear & Greed; AQE skew join for BTC/ETH vs salting; `explain("formatted")` for each. Code on a subset; final runs after D1 | ★★★★ |
| D4 | 🟡 Performance runner added for pruning, cache levels, bucketed joins, AQE/CBO and shuffle partitions; full measurements and Spark UI screenshots still need the bigger environment. **Performance experiments** (bigger environment, with A3's metastore): partition pruning proof, bucketed vs non-bucketed join, cache levels, AQE on/off, CBO on/off after `ANALYZE TABLE`, shuffle partition tuning; keep the result tables and Spark UI screenshots for the report (outside the repo) | ★★★★ |

### E: Serving and monitoring · total ★14

| # | Task | ★ |
|---|---|---|
| E1 | **Statistics job** (can start now, from `silver/klines`): correlation matrix → `gold/correlations`, return distribution, autocorrelation, rolling beta to BTC; `daily_stats` batch view | ★★★ |
| E2 | **Serving merge**: queries combining batch views (history) with realtime tables (today); Grafana panels for alerts, top movers and C's streaming lag metric | ★★ |
| E3 | **Streamlit app** on K8s: indicators, correlations heatmap, spread, ML predictions and clusters, market graph, alerts feed (fixtures until the real tables exist) | ★★★ |
| E4 | **Monitoring**: alert rules (streaming lag, no data for 5 min, batch duration > trigger, pod restarts, node memory pressure), Loki log aggregation; note the root cause of the laptop memory crisis (PSI up to 83%, nodes NotReady, driver restarts) for the report | ★★★ |
| E5 | **Final demo**: the demo runs from a **clean cluster in the bigger environment** with screenshots (this also covers the checkpoint rerun); backup video; tag `v1.0` | ★★★ |

---

## 5. Dependencies (so nobody waits)

| Who needs | What | From | Until it exists, use |
|---|---|---|---|
| Everyone | checkpoint fixes merged | A0 | nothing: do this first |
| B1 final benchmark, D3 final runs, D4 | `silver/trades` | D1 | a few days of bronze trades parsed locally |
| B2 MLlib, E1, E3 | `gold/indicators_1h` | D2 | fixture file; D2 needs only the existing `silver/klines` |
| B3 correlation graph | `gold/correlations` | E1 | fixture file |
| D4 CBO, bucketing | Hive Metastore | A3 | in-memory catalog; rerun once A3 is merged |
| D4, C3, C4 load test, A6 | bigger environment | A1 | develop on the laptop; measure only in the bigger environment |
| E3 Streamlit | predictions, clusters, graph results, alerts, spread | B2, B3, C2, D3 | fixture files |
| E2 lag panel | streaming lag metric | C4 | leave the panel marked "pending" |
| C, D parsers | Avro schemas and registry | B4 | keep JSON; switch when B4 merges |
| C, D, E clients | Kafka/Cassandra credentials | A5 | PLAINTEXT on the local profile |
| Everyone on a laptop | slice deploys | A2 | scale unneeded parts to 0 by hand, as in the checkpoint |

**Sharing the cluster while it lives on one laptop:** each member runs only their slice (`SLICE=...` from A2, or by hand until then) on their own machine. Joint runs of the full stack wait for the bigger environment. Everything is done when the requirement table in section 1 is all 🟢 and the demo runs from a clean cluster.

---

## 6. If time runs short: cut in this order (last = cut first)

1. **Must:** checkpoint fixes merged, `silver/trades` built, the bigger environment, all six Spark requirements (D1–D4, C1–C3, B1–B3, E1), working demo.
2. **Should:** security (A5), monitoring alerts (E4), failure drills (A6), Streamlit (E3), Hive Metastore (A3), laptop slices (A2).
3. **Could:** Avro migration (B4), managed Kubernetes run, large-scale load tests (part of C4), Airflow.

---

## 7. Working rules (same as checkpoint 1)

- Owners only edit their own folders; contract changes go through a reviewed PR to `contracts.py` / `docs/contracts.md`.
- One task per branch and PR, CI green, one reviewer.
- Keep every experiment's numbers and screenshots (outside the repo) on the day it runs, for the report.
- Do not add new docs to the repo; only update existing ones (`docs/data.md`, `deploy/README.md`, ...) where a task says so.
- Ask for a Claude Code plan per member (like `member-a-platform-plan.md`) when a member starts their list.
