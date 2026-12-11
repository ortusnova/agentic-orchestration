.PHONY: help test lint wheel

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-9s %s\n", $$1, $$2}'

test: ## Run the unit test suite
	uv run pytest -q

lint: ## Lint the Python source and tests
	uv run ruff check src tests

wheel: ## Build the wheel into dist/
	uv build --wheel
