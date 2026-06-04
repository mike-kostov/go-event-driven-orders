SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help up down ps logs generate proto sqlc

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

up: ## Start the stack (detached, build, wait for healthy); creates .env if missing
	@test -f .env || cp .env.example .env
	docker compose up -d --build --wait

down: ## Stop everything and remove volumes
	docker compose down -v

ps: ## Show compose service status
	docker compose ps

logs: ## Tail compose logs (Ctrl-C to stop)
	docker compose logs -f
