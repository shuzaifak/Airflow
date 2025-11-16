# APOD MLOps ETL Pipeline (Docker + Airflow + Postgres + DVC)

This repository creates a reproducible data-ingestion stack that fetches the NASA Astronomy Picture of the Day (APOD) payload, normalizes it, and stores the result in **both** Postgres and a CSV artifact. Every CSV snapshot is versioned with **DVC**, and the generated `.dvc` metadata is automatically committed by the DAG so Git + DVC capture a complete lineage trail.

The entire platform runs inside Docker containers: an Airflow Celery cluster, a Postgres instance for Airflow metadata, a dedicated APOD Postgres database, and Redis for the Celery broker. You only need Docker + Docker Compose installed locally.

## Architecture at a glance

- **Airflow DAG (`apod_daily_etl`)** orchestrates Extract → Transform → Load → DVC add → Git commit.
- **Postgres (apod-db)** stores the curated APOD table with an `ON CONFLICT` upsert for the run date.
- **CSV artifact (`data/apod_data.csv`)** represents the normalized record; DVC tracks it and produces `apod_data.csv.dvc`.
- **Git commit task** stages the `.dvc` file (and the dataset-level `.gitignore`) so that code + data stay locked together.
- **Docker image** extends `apache/airflow:2.10.2-python3.12` with Git, DVC, Pandas, psycopg2, etc., ensuring Airflow workers can run DVC/Git commands directly.

## Repository layout

```
├─ dags/                     # Airflow DAG definition (apod_etl_dag.py)
├─ data/                     # CSV artifacts (ignored by Git; tracked via DVC)
├─ db/init/                  # SQL bootstrap for the APOD Postgres database
├─ include/                  # Transformation helpers shared by DAG + tests
├─ tests/                    # Pytest/Unittest modules for local dev
├─ Dockerfile                # Custom Airflow image with Git + DVC
├─ docker-compose.yml        # Multi-service stack (Airflow, Postgres, Redis)
├─ requirements.txt          # Extra Python deps installed into the Airflow image
├─ .env.example              # Template for runtime configuration
└─ README.md
```

## Quick start (Docker)

1. **Prerequisites**
   - Docker Engine + Docker Compose plugin
   - Git configured with `user.name`/`user.email` (the DAG commits changes!)
   - An internet connection (for the NASA APOD API)

2. **Configure environment variables**
   ```bash
   cp .env.example .env
   # edit .env and set at least AIRFLOW_FERNET_KEY and NASA_APOD_API_KEY
   ```
   | Key | Purpose |
   | --- | --- |
   | `NASA_APOD_API_KEY` | Personal key (get one at https://api.nasa.gov). `DEMO_KEY` works but is rate limited. |
   | `AIRFLOW_FERNET_KEY` | Run `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` and paste the value. |
   | `APOD_DB_HOST_PORT` / `REDIS_HOST_PORT` | Host-side ports for debugging (optional). |

3. **Build the Airflow image + initialize metadata**
   ```bash
   docker compose up --build airflow-init
   ```
   The init job runs database migrations, creates an `admin:admin` Airflow account, and seeds the `nasa_apod_api_key` Airflow Variable.

4. **Start the platform**
   ```bash
   docker compose up -d airflow-webserver airflow-scheduler airflow-worker airflow-triggerer airflow-redis airflow-db apod-db
   ```
   (Or simply `docker compose up -d` to launch every service.)

5. **Trigger the DAG**
   - Visit http://localhost:8080 and log in with `admin / admin`.
   - Turn on the `apod_daily_etl` DAG and run it manually the first time.

After each run you should see:
- Fresh row(s) in the `apod_daily` table inside the `apod-db` container (`docker compose exec apod-db psql -U apod_user -d apod -c "select * from apod_daily order by apod_date desc limit 1"`).
- `data/apod_data.csv` updated with the latest APOD record.
- A new Git commit authored by the container user containing `data/apod_data.csv.dvc`.

## DVC + Git lineage

- The DAG runs `dvc add data/apod_data.csv --force` on every run, guaranteeing the `.dvc` file always points to the most recent snapshot.
- Git commits happen automatically if `git status` shows changes. Configure your global Git identity **before** starting the containers so commits have your name/email.
- To inspect the tracked versions from your host:
  ```bash
  dvc status        # requires the repo checkout on the host
  git log --oneline data/apod_data.csv.dvc
  ```
- To recover a historical artifact:
  ```bash
  git checkout <commit>
  dvc checkout
  ```
  You can run these commands either on the host or inside any Airflow container (`docker compose exec airflow-scheduler bash`).

## Helpful commands

```bash
# View Airflow logs for the ETL DAG
docker compose logs -f airflow-scheduler | grep apod_daily_etl

# Run unit tests on the host (no Docker needed)
pip install -r requirements.txt
python -m unittest tests.test_apod_processing

# Tear down everything (volumes persisted unless removed)
docker compose down
# Remove Postgres volumes as well
docker compose down -v
```

## Troubleshooting tips

- **Permission errors writing to the repo** – adjust `AIRFLOW_UID`/`AIRFLOW_GID` in `.env` to match your host UID/GID so container writes are owned by you.
- **DVC/Git commands failing in tasks** – make sure the entire repo is mounted at `/opt/airflow` (done in `docker-compose.yml`) and that Git user/email are configured globally on the host.
- **NASA API rate limits** – replace `DEMO_KEY` with a personal key; otherwise the `extract_data` task may hit HTTP 429.
- **Airflow connection errors** – the `AIRFLOW_CONN_POSTGRES_APOD` env var auto-creates the connection. If you rename `APOD_DB_CONN_ID`, update both `.env` and the DAG constant.

## Testing locally without Docker

While the primary deployment uses Docker, the helper module is fully testable on your host:
```bash
pip install -r requirements.txt
python -m unittest tests.test_apod_processing
```
This is useful for iterating on transformation logic without rebuilding containers.

## Extending the project

- Configure a remote DVC cache (S3/Azure/GCS) and update `dvc remote add -d ...` so artifacts persist outside the host machine.
- Add Great Expectations, Soda, or dbt checks before/after the load step for additional data-quality guarantees.
- Chain downstream DAGs (model training, dashboard refresh) from the Git commits produced here to keep code + data versions synchronized across the ML lifecycle.
