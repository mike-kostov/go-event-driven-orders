SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help up down ps logs generate proto sqlc migrate seed load lag chaos test lint

MODULES := order-ingest order-processor order-query tools/loadgen

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

generate: proto sqlc ## Regenerate all committed code (protobuf + sqlc)

proto: ## buf lint + generate protobuf Go into each Kafka-speaking service
	buf lint
	buf generate --template buf.gen.order-ingest.yaml
	buf generate --template buf.gen.order-processor.yaml
	cd order-ingest && go mod tidy
	cd order-processor && go mod tidy

sqlc: ## generate type-safe Go from SQL into order-processor + order-query
	sqlc generate
	cd order-processor && go mod tidy
	cd order-query && go mod tidy

migrate: ## Apply DB migrations against the running stack (one-shot)
	docker compose run --rm migrate

seed: ## Place an order and walk it PLACED -> CONFIRMED -> ... -> DELIVERED
	@INGEST=$${INGEST:-localhost:8080}; QUERY=$${QUERY:-localhost:8081}; set -e; \
	resp=$$(curl -fsS -X POST $$INGEST/orders -H 'Content-Type: application/json' \
	  -d '{"customer":"alice","items":[{"sku":"PIZZA","name":"Margherita","quantity":1,"unit_price_cents":1500}]}'); \
	id=$$(printf '%s' "$$resp" | sed -E 's/.*"order_id":"([^"]+)".*/\1/'); \
	echo "placed order $$id"; \
	for c in confirm prepare dispatch deliver; do \
	  curl -fsS -X POST $$INGEST/orders/$$id/$$c >/dev/null; \
	done; \
	for i in 1 2 3 4 5 6 7 8 9 10; do \
	  st=$$(curl -fsS $$QUERY/orders/$$id | sed -E 's/.*"state":"([^"]+)".*/\1/'); \
	  [ "$$st" = "DELIVERED" ] && break; sleep 0.3; \
	done; \
	echo "final state:"; curl -fsS $$QUERY/orders/$$id; echo

load: ## Drive sustained load at order-ingest (override: ARGS="-rate=200 -duration=30s -poison-pct=10")
	cd tools/loadgen && go run . $(ARGS)

lag: ## Show order-processor consumer-group lag
	docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-processor

chaos: ## Inject a poison burst, kill -9 the processor mid-flight, prove no loss
	bash scripts/chaos.sh

test: ## Run tests across all modules (set ARGS=-short to skip integration tests)
	@for m in $(MODULES); do echo "== $$m =="; (cd $$m && go test $(ARGS) ./...) || exit 1; done

lint: ## Run golangci-lint across all modules
	@for m in $(MODULES); do echo "== $$m =="; (cd $$m && golangci-lint run) || exit 1; done

up: ## Start the stack (detached, build, wait for healthy); creates .env if missing
	@test -f .env || cp .env.example .env
	docker compose up -d --build --wait

down: ## Stop everything and remove volumes
	docker compose down -v

ps: ## Show compose service status
	docker compose ps

logs: ## Tail compose logs (Ctrl-C to stop)
	docker compose logs -f
