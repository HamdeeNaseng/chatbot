# Makefile for Chatbot POC

.PHONY: help build up down restart logs clean test

help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Available targets:'
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build all Docker images
	docker-compose build

up: ## Start all services
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 10
	@echo "Services are starting up. Use 'make logs' to monitor."

down: ## Stop all services
	docker-compose down

restart: ## Restart all services
	docker-compose restart

logs: ## Show logs from all services
	docker-compose logs -f

logs-mcp: ## Show MCP server logs
	docker-compose logs -f mcp-server

logs-worker: ## Show CrewAI worker logs
	docker-compose logs -f crewai-worker

ps: ## Show service status
	docker-compose ps

health: ## Check API health
	@curl -s http://localhost/health | python -m json.tool

clean: ## Stop services and remove volumes
	docker-compose down -v

rebuild: ## Rebuild and restart all services
	docker-compose down
	docker-compose build --no-cache
	docker-compose up -d

test: ## Run a test chat request
	@echo "Sending test message..."
	@curl -X POST http://localhost/chat \
		-H "Content-Type: application/json" \
		-d '{"message": "Hello, this is a test!"}' | python -m json.tool

dev-mcp: ## Run MCP server locally
	cd mcp-server && pip install -r requirements.txt && python main.py

dev-worker: ## Run CrewAI worker locally
	cd crew-ai && pip install -r requirements.txt && python worker.py

shell-mcp: ## Open shell in MCP server container
	docker-compose exec mcp-server /bin/sh

shell-worker: ## Open shell in CrewAI worker container
	docker-compose exec crewai-worker /bin/sh

shell-redis: ## Open Redis CLI
	docker-compose exec redis redis-cli

install: ## Install local Python dependencies
	cd mcp-server && pip install -r requirements.txt
	cd crew-ai && pip install -r requirements.txt

format: ## Format Python code
	find . -name "*.py" -not -path "./venv/*" -exec black {} \;

lint: ## Lint Python code
	find . -name "*.py" -not -path "./venv/*" -exec pylint {} \;
