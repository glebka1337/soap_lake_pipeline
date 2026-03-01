.PHONY: up down logs-gen logs-dumper test-dag

up:
	docker compose up -d --build

down:
	docker compose down -v

logs-gen:
	docker compose logs -f event-generator

logs-dumper:
	docker compose logs -f s3-dumper

test-dag:
	@./test_dag.sh $(TASK) $(DATE)
