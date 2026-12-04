COMPOSE = docker compose --env-file .local/dev.env
.PHONY: check prepare up down reset smoke verify
prepare:
	bash scripts/prepare.sh
check:
	@unformatted=$$(gofmt -l .) || exit $$?; \
	if [ -n "$$unformatted" ]; then printf 'Run gofmt on:\n%s\n' "$$unformatted" >&2; exit 1; fi
	go vet ./...
	go test -race -count=1 ./...
up: prepare
	$(COMPOSE) up --build -d api
down:
	$(COMPOSE) down
reset:
	$(COMPOSE) down -v
smoke:
	python3 scripts/smoke.py
verify: check prepare
	bash scripts/verify.sh
