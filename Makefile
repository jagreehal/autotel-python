.PHONY: install test test-examples verify-examples lint format type-check ratchet quality semconv semconv-check clean build check-dist publish-testpypi publish-pypi

install:
	uv pip install -e ".[dev]"

test:
	pytest tests -v --cov=src --cov-report=term-missing

test-integration:
	pytest tests/integration -v

test-all:
	pytest tests -v --cov=src --cov-report=html

test-examples:
	python scripts/test_examples.py

verify-examples:
	python scripts/verify_examples.py

lint:
	ruff check .
	ruff format --check .

format:
	ruff format .

type-check:
	mypy src

ratchet:  # Same version as .github/workflows/autoratchet.yml. Needs Node.
	npx --yes autoratchet@0.8.0 check --base main . ':!tests'

quality: lint type-check test verify-examples

semconv:  # Regenerate src/autotel/semconv_genai.py from a semantic-conventions-genai checkout
	uv run --extra dev --with pyyaml python scripts/gen_semconv_genai.py $(SEMCONV_GENAI)

semconv-check:
	uv run --extra dev --with pyyaml python scripts/gen_semconv_genai.py $(SEMCONV_GENAI) --check

clean:
	rm -rf build dist *.egg-info
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

build: clean
	python -m build

check-dist:
	python -m twine check dist/*

publish-testpypi: build check-dist
	@echo "Publishing to TestPyPI..."
	python -m twine upload --repository testpypi dist/*

publish-pypi: build check-dist
	@echo "Publishing to PyPI..."
	@echo "⚠️  Make sure you've tested on TestPyPI first!"
	python -m twine upload dist/*
