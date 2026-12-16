PYTHON ?= python3
PYTEST ?= $(PYTHON) -m pytest
NPM ?= npm
IMAGE ?= ai-product-auditor:local
HARNESS_MODE ?= standalone
HARNESS_ARGS ?=

.PHONY: lint test build-web run harness docker-build docker-up docker-down

lint:
	$(PYTHON) -m ruff check service scripts tests

build-web:
	cd frontend && $(NPM) run build

test: build-web
	$(PYTEST) -v tests/service/

run:
	AUDIT_ENGINE_BACKEND=standalone AUDIT_MODE=standalone $(PYTHON) -m service.main

harness:
	$(PYTHON) scripts/eval_harness.py --mode $(HARNESS_MODE) $(HARNESS_ARGS)

docker-build:
	docker build -t $(IMAGE) .

docker-up:
	docker compose up -d

docker-down:
	docker compose down
