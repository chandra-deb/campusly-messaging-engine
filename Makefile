ifeq ($(strip $(COMPOSE_PROJECT_NAME)),)
COMPOSE_PROJECT_NAME := $(shell ref=$$(git symbolic-ref --quiet --short HEAD 2>/dev/null || git describe --tags --exact-match HEAD 2>/dev/null || git rev-parse --short HEAD 2>/dev/null || echo main); \
	if [ "$$ref" = "development" ] || [ "$$ref" = "main" ] || [ -z "$$ref" ]; then echo campusly-messaging-dev; \
	else slug=$$(printf '%s' "$$ref" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]/-/g; s/--*/-/g; s/^[_-]*//' | cut -c1-40 | sed 's/[_-]*$$//'); \
	echo "campusly-messaging-$${slug:-dev}"; fi)
endif
COMPOSE = docker compose --env-file .local/dev.env -p $(COMPOSE_PROJECT_NAME)
.DEFAULT_GOAL := check
.PHONY: check host-qualify prepare up down reset smoke verify project f3load f3-fixture
prepare:
	bash scripts/prepare.sh
check:
	@unformatted=$$(gofmt -l .) || exit $$?; \
	if [ -n "$$unformatted" ]; then printf 'Run gofmt on:\n%s\n' "$$unformatted" >&2; exit 1; fi
	go vet ./...
	go test -race -count=1 ./...
	(cd deployments/cluster/proxy && go vet ./... && go test -race -count=1 ./...)
	python3 -B -m unittest tests/test_sdk.py
	python3 -B -m unittest tests/test_sdk_fixtures.py
	python3 -B deployments/production/verify_production.py
	bash scripts/check_ts_sdk.sh
	python3 -B docs/experiments/f3.1/analysis/test_analysis.py
	python3 -B docs/experiments/f3.2/analysis/test_analysis.py
	python3 -B docs/experiments/f3.2/analysis/test_telemetry_analysis.py
	python3 -B -m unittest discover -s scripts/f3.2/telemetry/tests -t scripts/f3.2/telemetry
f3load:
	go build -trimpath -o .local/f3load ./cmd/f3load
f3-fixture:
	python3 -B docs/experiments/f3.1/analysis/test_analysis.py
	python3 docs/experiments/f3.1/analysis/analyze.py --run-dir docs/experiments/f3.1/analysis/fixtures/hand-computable --out .local/f3.1-fixture
host-qualify:
	python3 scripts/host_qualify.py
up: prepare
	$(COMPOSE) up --build -d api worker edge
down:
	$(COMPOSE) down
reset:
	$(COMPOSE) down -v
smoke:
	COMPOSE_PROJECT_NAME=$(COMPOSE_PROJECT_NAME) python3 scripts/smoke.py
verify: check prepare
	bash scripts/verify.sh
project:
	@echo $(COMPOSE_PROJECT_NAME)
