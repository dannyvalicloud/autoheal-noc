.PHONY: install test lint run up down demo kind-up k8s-deploy k8s-down

install:            ## local virtualenv + dependencies
	python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt

test:               ## full closed-loop test suite (no Kafka needed)
	python -m pytest -q

lint:
	ruff check .

run:                ## every service in one process, in-memory bus, API on :8080
	python -m autoheal.runner all

up:                 ## full stack on Kafka (Redpanda) with Docker Compose
	docker compose up --build -d
	@echo "API: http://localhost:8080/docs   Kafka console: http://localhost:8081"

down:
	docker compose down -v

demo:               ## scripted demo against a running API
	./scripts/demo.sh

kind-up:            ## local Kubernetes cluster with the image loaded
	kind create cluster --name autoheal || true
	docker build -t autoheal-noc:dev .
	kind load docker-image autoheal-noc:dev --name autoheal

k8s-deploy:         ## deploy to the current kubectl context
	kubectl apply -f k8s/namespace.yaml
	kubectl -n autoheal create configmap autoheal-policy --from-file=policy.yaml=config/policy.yaml \
	  --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -k k8s
	@echo "Then: kubectl -n autoheal port-forward svc/api 8080:8080"

k8s-down:
	kubectl delete namespace autoheal
