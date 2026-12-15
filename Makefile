# SPDX-License-Identifier: MIT

.PHONY: sync fmt fmt-check lint typecheck test pre-push

sync:
	uv sync

fmt:
	uv run ruff format src tests

fmt-check:
	uv run ruff format --check src tests

lint:
	uv run ruff check src tests

typecheck:
	uv run mypy src tests

test:
	uv run pytest

pre-push: fmt-check lint typecheck test
