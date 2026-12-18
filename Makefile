.PHONY: help test test-unit test-integration test-full test-cov lint format type-check build clean install-dev

help:
	@echo "Available commands:"
	@echo "  make install-dev  - Install development dependencies"
	@echo "  make test         - Run tests and report skips if MongoDB is unavailable"
	@echo "  make test-unit    - Run tests that do not require MongoDB"
	@echo "  make test-integration - Run integration tests (MongoDB required)"
	@echo "  make test-full    - Run all tests (MongoDB required)"
	@echo "  make test-cov     - Run tests with coverage report"
	@echo "  make lint         - Run linter (ruff)"
	@echo "  make format       - Format code (black)"
	@echo "  make type-check   - Run type checker (mypy)"
	@echo "  make build        - Build package"
	@echo "  make clean        - Clean build artifacts"

install-dev:
	python -m pip install -r requirements-dev.txt

test:
	python -m pytest tests/ -v

test-unit:
	python -m pytest tests/ -v -m "not integration"

test-integration:
	MONGODB_TEST_REQUIRED=1 python -m pytest tests/ -v -m integration

test-full:
	MONGODB_TEST_REQUIRED=1 python -m pytest tests/ -v

test-cov:
	python -m pytest tests/ -v
	@echo ""
	@echo "Coverage reports generated:"
	@echo "  - Terminal: displayed above"
	@echo "  - HTML: tests/htmlcov/index.html"
	@echo "  - JSON: tests/coverage.json"
	@echo "  - XML: tests/coverage.xml"

lint:
	ruff check src/ tests/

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

