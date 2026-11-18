.PHONY: setup sample test ui sync-check sync-issues explore hdfs-init batch-month stream clean
.DEFAULT_GOAL := test
PYTHON := $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
DATE ?= 2024-01

setup:
	python3 -m venv .venv
	.venv/bin/python -m pip install -r requirements.txt

sample:
	bash scripts/download_marinecadastre.sh --sample

test:
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -v

sync-check:
	$(PYTHON) scripts/sync_issues.py

sync-issues:
	$(PYTHON) scripts/sync_issues.py --apply

ui:
	@echo "Serving dashboard/ -> http://localhost:8000/u0_review.html (Ctrl+C to stop)"
	cd dashboard && $(PYTHON) -m http.server 8000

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
