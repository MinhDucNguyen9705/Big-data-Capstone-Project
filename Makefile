# Developer entrypoints. Works on Linux, macOS, WSL and Git Bash on Windows (needs GNU make).
# Owners: bootstrap targets are shared; cluster targets belong to A (Platform), data-download to D.

VENV    ?= .venv
PYTHON  ?= python3
ifeq ($(OS),Windows_NT)
  BIN := $(VENV)/Scripts
  PYTHON := python
else
  BIN := $(VENV)/bin
endif
PY := $(BIN)/python

.DEFAULT_GOAL := help
.PHONY: help install lint fmt test test-integration demo fixtures fixtures-check \
        build-images cluster-up cluster-down deploy smoke port-forward batch-run vm-start vm-tunnel k3s-up k3s-down data-download clean

help:  ## List targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

$(PY):
	$(PYTHON) -m venv $(VENV)

install: $(PY)  ## Create .venv and install cryptopipe with dev extras
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[dev]"

lint:  ## ruff check + format check
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .

fmt:  ## Auto-fix lint and format
	$(BIN)/ruff check --fix .
	$(BIN)/ruff format .

test:  ## Unit tests (no cluster needed)
	$(PY) -m pytest -m "not integration"

test-integration:  ## Tests that need the cluster (Kafka, HDFS, Cassandra)
	$(PY) -m pytest -m integration

demo:  ## Walking skeleton: fixture trades -> 1m OHLCV Parquet in local Spark
	$(BIN)/crypto demo local

fixtures:  ## Regenerate the seeded fixtures (tests/fixtures/make_fixtures.py)
	$(PY) tests/fixtures/make_fixtures.py

fixtures-check:  ## Verify committed fixtures match the seed
	$(PY) tests/fixtures/make_fixtures.py --check

# ---- owner A (Platform): scripts in deploy/scripts, see deploy/README.md --------------------------------------
# Works from PowerShell/cmd too: Windows make runs recipes with cmd.exe, so the scripts are started with Git Bash
# explicitly (plain `bash` there may be WSL's) and PROFILE / WITH_JOBS reach them as exported variables.
PROFILE ?= local
WITH_JOBS ?= 0
SECURE ?=
export PROFILE WITH_JOBS SECURE   # SECURE=1: A5 security layer; empty = follow the cluster (deploy/security)
ifeq ($(OS),Windows_NT)
  DEPLOY_BASH ?= "C:/Program Files/Git/bin/bash.exe"
else
  DEPLOY_BASH ?= bash
endif

build-images:  ## [owner A] Build cryptopipe-spark, -ingest and -hive images, load into kind
	$(DEPLOY_BASH) deploy/scripts/build-images.sh

cluster-up:  ## [owner A] Create the kind cluster, namespaces, shared ConfigMap, operators (PROFILE=local|lite|local-ha|k3s)
	$(DEPLOY_BASH) deploy/scripts/cluster-up.sh

cluster-down:  ## [owner A] Delete the local kind cluster (asks first; YES=1 to skip)
	$(DEPLOY_BASH) deploy/scripts/cluster-down.sh $(if $(YES),--yes)

deploy:  ## [owner A] Kafka, HDFS, Spark, History Server + others' install scripts (WITH_JOBS=1, SECURE=1, WITH_SCALING=1, WITH_AVRO=1)
	$(DEPLOY_BASH) deploy/scripts/deploy-all.sh

smoke:  ## [owner A] Smoke test: pods ready, topic counts, HDFS usage, Spark job, Cassandra rows
	$(DEPLOY_BASH) deploy/scripts/smoke-test.sh

port-forward:  ## [owner A] Port-forward NameNode UI, Spark UI, History Server, Grafana
	$(DEPLOY_BASH) deploy/scripts/port-forward.sh

batch-run:  ## [owner A] One-off run of a scheduled batch job: JOB=<name> [ARGS="..."] [WAIT=1]
	JOB="$(JOB)" ARGS="$(ARGS)" WAIT="$(WAIT)" $(DEPLOY_BASH) deploy/scripts/batch-run.sh

vm-start:  ## [owner A] On the VM after a start: wait for the cluster, clean leftovers, smoke test (deploy/vm)
	$(DEPLOY_BASH) deploy/scripts/vm-start.sh

vm-tunnel:  ## [owner A] On the laptop: SSH tunnel to the VM's UIs and Kafka [VM=crypto-vm ZONE=... | VM=user@host]
	VM="$(VM)" ZONE="$(ZONE)" $(DEPLOY_BASH) deploy/scripts/vm-tunnel.sh

k3s-up:  ## [owner A] On the VM: 3-host K3s cluster (this host + 2 agent VMs) for PROFILE=k3s (deploy/k3s, T7)
	$(DEPLOY_BASH) deploy/k3s/up.sh

k3s-down:  ## [owner A] On the VM: stop the K3s agent VMs [STOP_SERVER=1 | DELETE_AGENTS=1 | UNINSTALL=1]
	$(DEPLOY_BASH) deploy/k3s/down.sh

# ---- owner D (Batch and data), task A8 -----------------------------------------------------------------------
# Checkpoint dataset: 30 days of trades and 2 years of 1m klines for the tracked symbols (override on the command
# line, e.g. `make data-download TRADES_START=2025-09-01 TRADES_END=2025-09-02 SYMBOLS=BTCUSDT`).
DATA_DEST    ?= ./data/archive
SYMBOLS      ?= $(shell $(PY) -c "from cryptopipe.symbols import load_symbols; print(','.join(load_symbols().for_exchange('binance')))")
TRADES_START ?= 2025-09-01
TRADES_END   ?= 2025-09-30
KLINES_START ?= 2023-10-01
KLINES_END   ?= 2025-09-30

data-download:  ## [owner D] Download the checkpoint dataset from data.binance.vision
	$(BIN)/crypto backfill download --symbols $(SYMBOLS) --kind trades --start $(TRADES_START) --end $(TRADES_END) --dest $(DATA_DEST)
	$(BIN)/crypto backfill download --symbols $(SYMBOLS) --kind klines --start $(KLINES_START) --end $(KLINES_END) --dest $(DATA_DEST)

clean:  ## Remove caches and local Spark state
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log build dist src/*.egg-info
