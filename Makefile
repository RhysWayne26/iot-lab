.PHONY: up full demo test check down proto

up:
	docker compose up --build -d

full:
	docker compose --profile monitoring --profile logging up --build -d

demo:
	docker compose run --build --rm simulator -demo -rate=10

test:
	go test ./...

check:
	go vet ./...
	docker compose --profile '*' config --quiet

down:
	docker compose --profile '*' down

proto:
	protoc -I . --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. api/grpc/v1/telemetry.proto

.PHONY: smoke
smoke:
	./scripts/smoke.sh
