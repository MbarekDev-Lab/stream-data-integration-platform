.PHONY: up down clean rebuild ps logs register validate status

up:
	docker compose up -d --build

down:
	docker compose down

clean:
	docker compose down -v

rebuild:
	docker compose up -d --build --force-recreate

ps:
	docker compose ps

logs:
	docker compose logs --tail=200 -f

register:
	./scripts/register-connectors.sh

status:
	curl -fsS http://localhost:8083/connectors | python3 -m json.tool

validate:
	./scripts/validate-platform.sh
