# GeoData DAG — ReadMe

## Overview
This document describes the `geodata_etl_pipeline` DAG implemented in [dags/Geo_data.py](dags/Geo_data.py).

The DAG runs daily and performs a small ETL against the FRED API to retrieve tag metadata, transform it to a simple tabular form, and upsert into a Postgres table `fred_tags`.

## DAG summary
- DAG id: `geodata_etl_pipeline`
- Schedule: `@daily` (no catchup)
- Tasks (TaskFlow API):
  - `fetch_geo_fred_data()` — calls FRED API tags endpoint and returns JSON
  - `process_geo_fred_data(response)` — extracts `name`, `group_id`, `popularity`, `series_count`, `notes` into a list of dicts
  - `store_geo_fred_data(processed_data)` — creates `fred_tags` table if necessary and inserts/upserts rows using Postgres hook

## Table schema
The DAG creates the following table if it doesn't exist:

```sql
CREATE TABLE IF NOT EXISTS fred_tags (
    tag_id SERIAL PRIMARY KEY,
    name VARCHAR(255) UNIQUE NOT NULL,
    group_id VARCHAR(50),
    popularity INT,
    series_count INT,
    notes TEXT,
    created TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

The insert uses `ON CONFLICT (name) DO UPDATE` to keep tags up-to-date.

## Configuration & secrets
https://fred.stlouisfed.org/docs/api/fred/tags.html
- API key: The file currently contains a masked `api_key` placeholder. For security and portability, set the key as an Airflow Variable named `FRED_API_KEY` or store it in a Secret Backend and change the DAG to read it at runtime. Example change:

```python
from airflow.models import Variable
api_key = Variable.get("FRED_API_KEY")
```

- Postgres connection: The DAG uses `POSTGRES_CONN_ID = 'postgres_default'`. Ensure a matching Airflow connection exists and points to your Postgres instance.

## Dependencies
Ensure the runtime environment has at minimum:
- `requests`
- `pendulum`
- `apache-airflow` and `apache-airflow-providers-postgres` (or equivalent provider package for your Airflow version)

Add these to `requirements.txt` or your environment image.

## Running locally
If using Astronomer / Astro CLI:

```bash
astro dev start
# open Airflow UI at http://localhost:8080
```

Alternatively, start your local Airflow environment (ensure the metadata DB and connections are configured). Set the `FRED_API_KEY` Airflow Variable via UI or CLI:

```bash
airflow variables set FRED_API_KEY "<your-key>"
```

Trigger the DAG from the UI or via CLI:

```bash
airflow dags trigger geodata_etl_pipeline
```

## Notes & gotchas
- Replace the masked API key; do not commit secrets to source control.
- The DAG imports `airflow_windows_patch` and `airflow_logging_patch` from the parent directory — confirm these patches are intended and compatible with your Airflow runtime.
- Table schema uses `name` as unique index for idempotent upserts.

## Troubleshooting
- If requests fail, check network access and that the `FRED_API_KEY` is valid.
- If DB inserts fail, verify `postgres_default` connection and DB permissions.

---

Created from [dags/Geo_data.py](dags/Geo_data.py). Use this file as a reference for configuration and deployment.
