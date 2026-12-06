.PHONY: install test sample run-local up down lint

install:          ## local dev environment (needs Java 17+)
	python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt

test:
	.venv/bin/python -m pytest -q

lint:
	.venv/bin/ruff check .

sample:           ## synthetic month, no internet needed
	.venv/bin/python pipeline/sample_data.py --year 2024 --month 1

run-local:        ## run the Spark job without Airflow
	.venv/bin/python pipeline/job.py --year 2024 --month 1

up:               ## Airflow UI on http://localhost:8080
	echo "AIRFLOW_UID=$$(id -u)" > .env
	docker compose up -d --build

down:
	docker compose down
