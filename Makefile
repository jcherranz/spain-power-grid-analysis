# Spain Power Grid Analysis
# Run: make help | make test | make analyze | make clean

PYTHON  := python3
CODE    := code
OUTPUTS := outputs
LOGS    := logs

.PHONY: setup test analyze clean help check

help: ## Show available targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

setup: ## Install Python dependencies
	$(PYTHON) -m pip install -r requirements.txt

test: ## Run tests (connection + dependency check)
	$(PYTHON) $(CODE)/test_connection.py

analyze: ## Run simple power analyzer
	$(PYTHON) $(CODE)/simple_power_analyzer.py

clean: ## Remove generated outputs and logs
	rm -rf $(OUTPUTS)/*.xlsx $(OUTPUTS)/*.csv $(LOGS)/*.log

check: ## Verify project structure and dependencies
	@echo "Checking Python..."
	@$(PYTHON) --version
	@echo "Checking dependencies..."
	@$(PYTHON) -c "import requests, pandas, openpyxl; print('All dependencies OK')"
	@echo "Checking project structure..."
	@test -f CLAUDE.md && echo "  CLAUDE.md: OK" || echo "  CLAUDE.md: MISSING"
	@test -f Makefile && echo "  Makefile: OK" || echo "  Makefile: MISSING"
	@test -d docs && echo "  docs/: OK" || echo "  docs/: MISSING"
	@test -d code && echo "  code/: OK" || echo "  code/: MISSING"
