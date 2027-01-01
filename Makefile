PY = .venv/bin/python
export PYTHONPATH := src
.PHONY: setup test demo verify live
setup:
	python3 -m venv .venv
	$(PY) -m pip install --disable-pip-version-check $(if $(wildcard artifacts/wheels/*.whl),--no-index --find-links artifacts/wheels) -r requirements.txt
test:
	$(PY) -m unittest discover -s tests -v
demo:
	$(PY) -m atlas.batch demo
verify: test
	$(PY) -m atlas.batch verify
live:
	$(PY) -m atlas.batch live

.PHONY: audit
audit:
	$(PY) -m atlas.audit

export OPENBLAS_NUM_THREADS := 1
export OMP_NUM_THREADS := 2
export SPARK_LOCAL_IP := 127.0.0.1
.PHONY: java-check lake bench compare iceberg replay forecast engines
engines:
	$(PY) -m pip install -r requirements-engines.txt -c requirements-lock.txt
java-check:
	$(PY) -m atlas.jobs.java
lake:
	$(PY) -m atlas.jobs.lake
bench: lake
	$(PY) benchmarks/compare.py duckdb
compare: java-check bench
	@$(PY) -c "import pyspark" 2>/dev/null || $(MAKE) engines
	$(PY) benchmarks/compare.py spark
iceberg: lake
	$(PY) -m atlas.jobs.iceberg
replay: lake
	$(PY) -m atlas.replay
forecast: lake
	$(PY) -m atlas.forecast


# Keep JVM and model work sequential even if make is invoked with -j.
.NOTPARALLEL:
.PHONY: pipeline
pipeline: audit compare iceberg forecast replay report

.PHONY: report
report:
	$(PY) -m atlas.report

COMPOSE = docker compose --env-file artifacts/local.env --profile stream
.PHONY: platform stream-up monitor-up stream-down drill backfill
platform: setup
	$(PY) -m pip install -r requirements-platform.txt
artifacts/local.env:
	@mkdir -p artifacts
	@umask 077 && echo ATLAS_PASSWORD=$$(openssl rand -hex 24) > $@
stream-up: artifacts/local.env
	$(COMPOSE) up -d --wait
monitor-up: artifacts/local.env
	$(COMPOSE) --profile monitor up -d --build --wait
stream-down:
	$(COMPOSE) --profile monitor --profile cdc down
drill: stream-up
	./atlas stream drill --events $(or $(EVENTS),10000) --crash $(or $(CRASH),after-db)
backfill:
	./atlas ingest --start "$(START)" --end "$(END)"
.PHONY: cdc
cdc: artifacts/local.env
	$(COMPOSE) --profile cdc up -d --wait
	@set -a; . ./artifacts/local.env; $(PY) -m atlas.cdc
.PHONY: warehouse workload
artifacts/dbt-env/bin/dbt: requirements-dbt.txt
	python3 -m venv artifacts/dbt-env
	artifacts/dbt-env/bin/python -m pip install -r requirements-dbt.txt
	touch $@
warehouse: artifacts/dbt-env/bin/dbt
	$(PY) -m atlas.warehouse
workload:
	$(PY) -m atlas.workload --count $(or $(EVENTS),10000)

.PHONY: dev lint api-test serve airflow-setup airflow-test flink
dev:
	$(PY) -m pip install -r requirements-dev.txt
lint:
	.venv/bin/ruff check --isolated src tests integration scripts airflow/dags benchmarks monitoring
	.venv/bin/ruff format --isolated --check src tests integration scripts airflow/dags benchmarks monitoring
	.venv/bin/mypy --ignore-missing-imports src/atlas/config.py
api-test:
	$(PY) -m pytest -q integration
serve:
	@test -n "$$ATLAS_API_TOKEN" || { echo 'Set ATLAS_API_TOKEN first'; exit 1; }
	$(PY) -m uvicorn atlas.api:app --host 127.0.0.1 --port 18000 --limit-concurrency 16
airflow-setup:
	python3 -m venv artifacts/airflow-env
	artifacts/airflow-env/bin/python -m pip install -r requirements-airflow.txt
	@umask 077; test -f artifacts/airflow.key || artifacts/airflow-env/bin/python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())' > artifacts/airflow.key
	airflow/local db migrate
airflow-test:
	airflow/local dags test atlas_monthly "$(MONTH)-01" -c '{"month":"$(MONTH)"}'
flink: stream-up
	$(PY) -m atlas.flink "$(RUN)"

.PHONY: quality
quality:
	$(PY) -m atlas.quality

.PHONY: platform-demo
platform-demo: monitor-up
	./atlas dataset register boundaries fixtures/cases.csv --owner transportation
	./atlas ingest boundaries
	./atlas ingest
	$(MAKE) audit lake iceberg warehouse forecast replay report
	@set -a; . ./artifacts/local.env; $(PY) -m atlas.demonstration

# Lightweight local board. The default source is public station availability.
LIVE_PY = artifacts/live-env/bin/python
.PHONY: now observe study
artifacts/live-env/.ready: requirements-live.txt
	python3 -m venv artifacts/live-env
	$(LIVE_PY) -m pip install --disable-pip-version-check -r requirements-live.txt
	touch $@
now: artifacts/live-env/.ready
	$(LIVE_PY) -m atlas.live --source $(or $(SOURCE),bike) --port $(or $(PORT),8765)
observe: artifacts/live-env/.ready
	$(LIVE_PY) -m atlas.live --source $(or $(SOURCE),bike) --once
study: setup
	$(PY) -m atlas.year

.PHONY: proof check-results
check-results:
	python3 scripts/check_decisions.py
proof: check-results artifacts/live-env/.ready
	$(LIVE_PY) -m atlas.drill
.PHONY: review
review: artifacts/live-env/.ready
	$(LIVE_PY) -m atlas.review --source $(or $(SOURCE),bike) --replay
