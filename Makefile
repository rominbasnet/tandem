PYTHON ?= python3
.DEFAULT_GOAL := help

.PHONY: help demo demo-failure cluster-up test test-integration test-chaos benchmark compose-init compose-up compose-down

help:
	@echo "make demo-failure | cluster-up | test | test-integration | benchmark | compose-init | compose-up | compose-down"

demo demo-failure test-chaos:
	$(PYTHON) -m replicastore demo

cluster-up:
	$(PYTHON) -m replicastore up

test:
	$(PYTHON) -m unittest discover -v

test-integration:
	$(PYTHON) -m unittest tests.test_cluster -v

benchmark:
	$(PYTHON) -m tests.benchmark

compose-init:
	$(PYTHON) deploy/init.py

compose-up:
	docker compose --profile monitoring up --build -d

compose-down:
	docker compose --profile monitoring down
