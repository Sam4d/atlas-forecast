# Baseline at 579ff5d

Makefile and requirements drive execution. data/manifest.json and fixtures/cases.csv define inputs. src/atlas contains batch, audit, jobs (lake, Java, Iceberg), replay, forecast and report. sql/counts.sql and streaming/queue.sql define reference semantics. benchmarks/compare.py measures engines. tests contains three suites. docs holds A1, architecture, template, results and frozen evidence. No CI workflow at baseline.
