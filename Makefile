# Sensor Event Pipeline — Makefile
.PHONY: up down restart logs produce api-test clean ps

## Bring the full stack up (detached)
up:
	docker compose up --build -d rabbitmq postgres api consumer
	@echo ""
	@echo "  Stack is up!"
	@echo "  API:            http://localhost:5000"
	@echo "  RabbitMQ UI:    http://localhost:15672  (sensor_user / sensor_pass)"
	@echo ""

## Stop and remove containers (keep volumes)
down:
	docker compose down

## Stop + remove containers AND volumes (full reset)
clean:
	docker compose down -v --remove-orphans

## Restart a specific service, e.g.: make restart svc=api
restart:
	docker compose restart $(svc)

## Tail logs for all services (or a specific one: make logs svc=consumer)
logs:
ifdef svc
	docker compose logs -f $(svc)
else
	docker compose logs -f
endif

## Container status
ps:
	docker compose ps

## Publish a batch of simulated sensor events
produce:
	docker compose run --rm producer

## Quick smoke-test the REST API
api-test:
	@echo "\n--- Health ---"
	curl -s http://localhost:5000/health | python3 -m json.tool
	@echo "\n--- Event Types ---"
	curl -s http://localhost:5000/api/v1/events/types | python3 -m json.tool
	@echo "\n--- Sensors ---"
	curl -s http://localhost:5000/api/v1/sensors | python3 -m json.tool
	@echo "\n--- Latest 5 events ---"
	curl -s "http://localhost:5000/api/v1/events?limit=5" | python3 -m json.tool
	@echo "\n--- Critical events ---"
	curl -s "http://localhost:5000/api/v1/events?severity=critical&limit=5" | python3 -m json.tool
	@echo "\n--- Stats ---"
	curl -s http://localhost:5000/api/v1/events/stats | python3 -m json.tool
