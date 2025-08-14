APP_NAME=multi-tenant-messaging
BIN=bin/$(APP_NAME)

run:
	go run ./cmd/server

build:
	go build -o $(BIN) ./cmd/server

test:
	go test ./... -v


docker-up:
	docker compose up -d

docker-down:
	docker compose down -v
