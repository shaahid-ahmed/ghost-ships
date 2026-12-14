.PHONY: setup setup-dev sample test test-spark ui sync-check sync-issues explore hdfs-init batch-month stream clean
.DEFAULT_GOAL := test
PYTHON := $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
DATE ?= 2024-01

setup:
	python3 -m venv .venv
	.venv/bin/python -m pip install -r requirements.txt

SPARK_PYTHON ?= python3.11

setup-dev:
	@$(SPARK_PYTHON) -c 'import sys; v = sys.version_info[:2]; sys.exit(0 if (3, 8) <= v <= (3, 11) else "PySpark 3.5.3 needs Python 3.8-3.11 (NYU runs 3.11.2); found %d.%d. Install python@3.11 or set SPARK_PYTHON=..." % v)'
	$(SPARK_PYTHON) -m venv --clear .venv
	.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock

sample:
	bash scripts/download_marinecadastre.sh --sample

test:
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -v

test-spark:
	PYSPARK_PYTHON=$(PYTHON) PYTHONPATH=src $(PYTHON) -m unittest tests.test_coverage_gaps_spark tests.test_coverage_grid_spark tests.test_q1_spark_input tests.test_q1_silver_input tests.test_q1_silver_real_check tests.test_lake_silver_spark tests.test_lake_silver_day tests.test_gs05_publish_preselection tests.test_gs05_publish_silver_day tests.test_replay_driver tests.test_close_pairs_silver tests.test_identity_evidence_spark tests.test_identity_evidence_silver -v

sync-check:
	$(PYTHON) scripts/sync_issues.py

sync-issues:
	$(PYTHON) scripts/sync_issues.py --apply

ui:
	@echo "Serving dashboard/ -> http://localhost:8000/u0_review.html (synthetic) and /u1_pilot_map.html (pilot; needs scripts/build_ui_snapshot.py) and /u2_close_pairs.html (GS-07 day; needs scripts/build_close_pair_snapshot.py) and /u2_review.html (U2 labelling; needs scripts/u2_review.py bundle) and /u3_replay.html (partial U3; scripts/build_u3_snapshot.py --synthetic) (Ctrl+C to stop)"
	cd dashboard && $(PYTHON) -m http.server 8000 --bind 127.0.0.1

explore:
	.venv/bin/python -m jupyterlab notebooks/

hdfs-init:
	bash scripts/setup_hdfs.sh --sample

batch-month:
	$(PYTHON) jobs/batch_build.py --config configs/config.yaml --date "$(DATE)"

stream:
	$(PYTHON) jobs/streaming_detect.py --config configs/config.yaml

clean:
	@printf '%s\n' 'No data or checkpoints deleted. Remove only selected disposable caches manually.'
