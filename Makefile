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
