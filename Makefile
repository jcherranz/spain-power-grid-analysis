# Spain Power Grid Analysis
# Run: make help | make test | make analyze | make clean

PYTHON  := .venv/bin/python
OUTPUTS := outputs
LOGS    := logs

.PHONY: setup test analyze analyze-sub clean help check

help: ## Show available targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

setup: ## Create venv and install dependencies
	python3 -m venv .venv
	.venv/bin/pip install -e ".[dev]"

test: ## Run unit tests
	$(PYTHON) -m pytest

analyze: ## Run region analysis (Madrid)
	$(PYTHON) -m power_grid region --name madrid

analyze-sub: ## Run substation analysis (SET Los Vientos)
	$(PYTHON) -m power_grid substation 170140947

clean: ## Remove generated outputs, logs, and cache
	rm -rf $(OUTPUTS)/*.xlsx $(OUTPUTS)/*.csv $(OUTPUTS)/*.geojson $(LOGS)/*.log cache/

check: ## Verify project structure and dependencies
	@echo "Checking Python..."
	@$(PYTHON) --version
	@echo "Checking dependencies..."
	@$(PYTHON) -c "import requests, pandas, openpyxl; print('All dependencies OK')"
	@echo "Checking package..."
	@$(PYTHON) -c "import power_grid; print(f'power_grid v{power_grid.__version__}')"
	@echo "Checking project structure..."
	@test -f pyproject.toml && echo "  pyproject.toml: OK" || echo "  pyproject.toml: MISSING"
	@test -d src/power_grid && echo "  src/power_grid/: OK" || echo "  src/power_grid/: MISSING"
	@test -d tests && echo "  tests/: OK" || echo "  tests/: MISSING"
