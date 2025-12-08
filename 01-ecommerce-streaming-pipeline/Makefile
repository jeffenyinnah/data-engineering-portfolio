

.Phony: all up build down db-status db

all: build up
up:
	docker compose up -d

build:
	docker compose build

down:
	docker compose down

db-status:
	docker exec -it postgres psql -U dataeng -d ecommerce -c "\dt"

db:
	docker exec -it postgres psql -U dataeng -d ecommerce