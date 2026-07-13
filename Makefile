PYTHON ?= python3
VENV ?= .venv

.PHONY: install run once test doctor

install:
	$(PYTHON) -m venv $(VENV)
	$(VENV)/bin/pip install --upgrade pip
	$(VENV)/bin/pip install -e . pytest

run:
	$(VENV)/bin/workflow-orchestrator

once:
	$(VENV)/bin/workflow-orchestrator --once

test:
	$(VENV)/bin/pytest -q

doctor:
	./scripts/doctor.sh
