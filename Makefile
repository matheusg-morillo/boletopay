COMPOSE       := docker compose
COMPOSE_DEBUG := $(COMPOSE) -f compose.yaml -f compose.debug.yaml

.DEFAULT_GOAL := help
.PHONY: help up debug down clean ps logs smoke chaos test verify

help: ## List the targets
	@grep -E '^[a-z]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'

up: ## Build and start the stack
	$(COMPOSE) up -d --build --wait

debug: ## Same as up, with JDWP on localhost:5005-5008 (payment, balance, settlement, mock-settlement)
	$(COMPOSE_DEBUG) up -d --build --wait

down: ## Stop the stack and remove its containers
	$(COMPOSE) down

clean: ## Same as down, and delete the volumes (Postgres and Kafka data)
	$(COMPOSE) down -v

ps: ## Show the containers
	$(COMPOSE) ps

logs: ## Follow the logs (make logs s=payment for one service)
	$(COMPOSE) logs -f --tail=100 $(s)

smoke: ## Run the guided tour against a running stack
	./smoke.sh

chaos: ## Stop one service at a time against a running stack
	./chaos.sh

test: ## Unit tests
	./mvnw test

verify: ## Unit and integration tests (needs Docker)
	./mvnw verify
