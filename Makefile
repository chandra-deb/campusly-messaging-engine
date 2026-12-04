COMPOSE = docker compose --env-file .local/dev.env
.PHONY: prepare up down smoke verify
prepare:
	bash scripts/prepare.sh
up: prepare
	$(COMPOSE) up --build -d api
down:
	$(COMPOSE) down
smoke:
	python3 scripts/smoke.py
verify: prepare
	bash scripts/verify.sh
