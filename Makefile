.PHONY: help test test-unit test-integration test-full test-integration-local test-full-local test-cov lint format type-check build clean install-dev install-integration test-package smoke

help:
	@echo "Available commands:"
	@echo "  make install-dev  - Install development dependencies"
	@echo "  make install-integration - Install development and MongoDB test dependencies"
	@echo "  make test-package - Build and check the wheel in a clean environment"
	@echo "  make smoke        - Alias for test-package (release check)"
	@echo "  make test         - Run tests and report skips if MongoDB is unavailable"
	@echo "  make test-unit    - Run tests that do not require MongoDB"
	@echo "  make test-integration - Run integration tests (MongoDB required)"
	@echo "  make test-full    - Run all tests (MongoDB required)"
	@echo "  make test-integration-local - Run integration tests on a temporary local mongod"
	@echo "  make test-full-local - Run all tests on a temporary local mongod"
	@echo "  make test-cov     - Run tests with coverage report"
	@echo "  make lint         - Run linter (ruff)"
	@echo "  make format       - Format code (black)"
	@echo "  make type-check   - Run type checker (mypy)"
	@echo "  make build        - Build package"
	@echo "  make clean        - Clean build artifacts"

install-dev:
	python -m pip install -r requirements-dev.txt

install-integration:
	python -m pip install -r requirements-integration.txt

test-package:
	python scripts/test_package.py

smoke: test-package

test:
	python -m pytest tests/ -v

test-unit:
	python -m pytest tests/ -v -m "not integration"

test-integration:
	MONGODB_TEST_REQUIRED=1 python -m pytest tests/ -v -m integration

test-full:
	MONGODB_TEST_REQUIRED=1 python -m pytest tests/ -v

test-integration-local:
	python scripts/run_mongodb_tests.py integration

test-full-local:
	python scripts/run_mongodb_tests.py full

test-cov:
	python -m pytest tests/ -v
	@echo ""
	@echo "Coverage reports generated:"
	@echo "  - Terminal: displayed above"
	@echo "  - HTML: tests/htmlcov/index.html"
	@echo "  - JSON: tests/coverage.json"
	@echo "  - XML: tests/coverage.xml"

lint:
	ruff check src/ tests/ scripts/

format:
	black src/ tests/ examples/

type-check:
	mypy src/

build:
	python -m build

clean:
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf tests/htmlcov/
	rm -f tests/coverage.json tests/coverage.xml tests/.coverage
	find . -type d -name __pycache__ -exec rm -r {} +
	find . -type f -name "*.pyc" -delete

