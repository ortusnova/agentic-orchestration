.PHONY: help test lint frontend

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-9s %s\n", $$1, $$2}'

test: ## Run the frontend unit tests
	cd frontend && npx vitest run

lint: ## Type-check the frontend
	cd frontend && npm run check

frontend: ## Build the frontend into frontend/dist
	cd frontend && npm ci --silent && npx vite build --logLevel warn
