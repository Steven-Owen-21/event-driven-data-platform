.PHONY: setup test-unit test-property test-integration lint format deploy-local teardown-local generate-sample-events clean

# Python virtual environment
VENV := .venv
PYTHON := $(VENV)/bin/python
PIP := $(VENV)/bin/pip

ifeq ($(OS),Windows_NT)
	PYTHON := $(VENV)/Scripts/python
	PIP := $(VENV)/Scripts/pip
endif

# Setup development environment
setup:
	python -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements-dev.txt
	@echo "Development environment ready."

# Run unit tests
test-unit:
	$(PYTHON) -m pytest tests/unit/ -m unit -v --tb=short

# Run property-based tests
test-property:
	$(PYTHON) -m pytest tests/property/ -m property -v --tb=short

# Run integration tests (requires LocalStack)
test-integration:
	$(PYTHON) -m pytest tests/integration/ -m integration -v --tb=short

# Run all tests
test: test-unit test-property test-integration

# Lint code
lint:
	$(PYTHON) -m ruff check src/ tests/
	$(PYTHON) -m mypy src/

# Format code
format:
	$(PYTHON) -m black src/ tests/
	$(PYTHON) -m ruff check --fix src/ tests/

# Deploy to LocalStack
deploy-local:
	docker compose up -d
	$(PYTHON) scripts/deploy_local.py

# Tear down LocalStack
teardown-local:
	docker compose down -v

# Generate sample events for local testing
generate-sample-events:
	$(PYTHON) scripts/generate_events.py

# Clean build artifacts
clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
	find . -type d -name .mypy_cache -exec rm -rf {} +
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	rm -rf .coverage htmlcov/
