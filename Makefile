-include .env.example
-include .env

export

.PHONY: generate generate-proto migrate migrate-down run dev lint test test-integration docker-up docker-down

generate: generate-proto
	go tool oapi-codegen \
		-generate types,chi-server,spec \
		-package api \
		-include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready \
		-o api/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml
	go generate ./...

generate-proto:
	mkdir -p internal/generated
	protoc -I contracts/proto \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	go run ./cmd/service

dev: migrate
	$(MAKE) run

lint:
	golangci-lint run

test:
	go test -race -count=2 -cover ./...

test-integration: migrate
	go test -race -count=2 -tags=integration ./internal/repository/... ./internal/container/...

docker-up: migrate
	DATABASE_URL="$(subst @localhost:,@host.docker.internal:,$(DATABASE_URL))" \
	OTEL_EXPORTER_OTLP_ENDPOINT="$(subst localhost,host.docker.internal,$(OTEL_EXPORTER_OTLP_ENDPOINT))" \
	PUSH_GRPC_ADDR="$(subst localhost,host.docker.internal,$(PUSH_GRPC_ADDR))" \
	BROKER_BROKERS="$(subst localhost,host.docker.internal,$(BROKER_BROKERS))" \
		docker compose up --build

docker-down:
	docker compose down
