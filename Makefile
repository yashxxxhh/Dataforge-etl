.PHONY: up down build logs test shell-scheduler shell-db clean status trigger

# ── Docker ────────────────────────────────────────────────────────────────────
up:
	docker compose up --build -d
	@echo "\n✓ Stack is up. Airflow UI → http://localhost:8080  (admin / admin)\n"

down:
	docker compose down

build:
	docker compose build --no-cache

logs:
	docker compose logs -f airflow-scheduler airflow-webserver

status:
	docker compose ps

# ── Airflow ───────────────────────────────────────────────────────────────────
trigger:
	docker exec dataforge-airflow-scheduler \
		airflow dags trigger dataforge_etl_pipeline
	@echo "✓ Pipeline triggered — check http://localhost:8080"

trigger-incremental:
	docker exec dataforge-airflow-scheduler \
		airflow dags trigger dataforge_incremental

list-dags:
	docker exec dataforge-airflow-scheduler airflow dags list

# ── Database ──────────────────────────────────────────────────────────────────
shell-db:
	docker exec -it dataforge-postgres-data psql -U dataforge -d dataforge

runs:
	docker exec dataforge-postgres-data \
		psql -U dataforge -d dataforge -c \
		"SELECT batch_id, source_type, records_read, records_loaded, status, \
		        ROUND(EXTRACT(EPOCH FROM (finished_at - started_at))::numeric, 2) AS secs \
		 FROM dataforge.pipeline_runs ORDER BY started_at DESC LIMIT 10;"

violations:
	docker exec dataforge-postgres-data \
		psql -U dataforge -d dataforge -c \
		"SELECT source_type, field_name, violation_type, COUNT(*) AS n \
		 FROM dataforge.quality_violations \
		 GROUP BY 1,2,3 ORDER BY 4 DESC;"

# ── Dev / test ────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v

shell-scheduler:
	docker exec -it dataforge-airflow-scheduler bash

clean:
	docker compose down -v
	find . -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
	@echo "✓ Volumes removed and caches cleared"
