COMPOSE = docker compose -f ../deploy/local/compose.yaml

.PHONY: generate up image loadgen-image status validate test loadgen-test down reset

generate:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/node/v1/node.proto

up:
	$(COMPOSE) up -d --build --wait --remove-orphans

image:
	$(COMPOSE) build

loadgen-image:
	docker build -f loadgen/Dockerfile -t prototype-loadgen .

status:
	$(COMPOSE) ps

validate:
	$(COMPOSE) config --quiet

test:
	go test ./...

loadgen-test:
	python -m pytest -q loadgen

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down --volumes
