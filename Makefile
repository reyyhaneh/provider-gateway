.DEFAULT_GOAL := help

DOCKER ?= docker
COMPOSE = $(DOCKER) compose
SERVICE ?= web
ARGS ?=

.PHONY: help up down build restart reload ps logs test migrate migrations superuser shell bash dbshell check manage benchmark

help: ## Show available shortcuts
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  make %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Build and start services in the background
	$(COMPOSE) up -d --build

down: ## Stop services (keep database volumes)
	$(COMPOSE) down

build: ## Build the web image
	$(COMPOSE) build web

restart: ## Restart a service (default: web; SERVICE=redis)
	$(COMPOSE) restart $(SERVICE)

reload: ## Recreate web to load changes from .env
	$(COMPOSE) up -d --force-recreate web

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Follow service logs (default: web; SERVICE=redis)
	$(COMPOSE) logs --tail 100 -f $(SERVICE)

test: ## Run tests (optional: ARGS="tests/test_persistence.py -v")
	$(COMPOSE) exec -T web python -m pytest -q $(ARGS)

migrate: ## Apply database migrations
	$(COMPOSE) exec web python manage.py migrate

migrations: ## Generate migrations (optional: ARGS=gateway)
	$(COMPOSE) exec web python manage.py makemigrations $(ARGS)

superuser: ## Create a Django admin user interactively
	$(COMPOSE) exec web python manage.py createsuperuser

shell: ## Open the Django Python shell
	$(COMPOSE) exec web python manage.py shell

bash: ## Open a shell inside the web container
	$(COMPOSE) exec web /bin/sh

dbshell: ## Open PostgreSQL using its configured database/user
	$(COMPOSE) exec db sh -c 'exec psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

check: ## Run Django system checks
	$(COMPOSE) exec -T web python manage.py check

manage: ## Run any Django command (example: ARGS="showmigrations")
	$(COMPOSE) exec web python manage.py $(ARGS)

benchmark: ## Run a paced load test (ARGS="--concurrency 1 --duration 60")
	$(COMPOSE) exec -T web python scripts/benchmark.py $(ARGS)
