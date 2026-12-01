# BNM Exchange Rate ETL Pipeline

A daily batch ETL pipeline that pulls Bank Negara Malaysia (BNM) exchange rates, loads them into a layered PostgreSQL warehouse (`raw` → `mart`), and is orchestrated with Apache Airflow. Everything runs in Docker Compose inside GitHub Codespaces.

**What it does:** every day at 21:30 (Malaysia time) Airflow downloads BNM's daily 09:00 exchange-rate snapshot, keeps the last 5 years for 6 focus currencies (USD, SGD, EUR, GBP, CNY, JPY), and loads buying, selling and middle rates into analysis-ready tables.

## Architecture

```mermaid
flowchart LR
    A[BNM open data<br/>daily parquet] --> B[extract<br/>last 5 years]
    B --> C[load_raw]
    B --> D[transform_load<br/>unpivot + checks]
    C --> D
    C -.-> R[(raw schema)]
    D -.-> M[(mart schema)]
    M --> V[v_exchange_rates view]
```

## Tech stack

| Area | Tools |
|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor, TaskFlow API) |
| Warehouse | PostgreSQL 16 |
| Processing | Python, pandas, pyarrow, psycopg2 |
| Infrastructure | Docker Compose, GitHub Codespaces (devcontainer) |
| Testing | pytest (transform logic) |

## The pipeline

DAG `bnm_fx_daily`, schedule `30 21 * * *` (Asia/Kuala_Lumpur), `catchup=False`, 2 retries, one active run at a time.

| Task | What it does |
|---|---|
| `init_schema` | Creates the `raw` and `mart` schemas and tables if they don't exist (safe to re-run) |
| `extract` | Downloads the BNM parquet, keeps a rolling 5-year window, saves a dated snapshot under `data/raw/dt=YYYY-MM-DD/` |
| `load_raw` | Upserts the wide snapshot into `raw.bnm_exchange_rates` |
| `transform_load` | Unpivots the wide table to long format, filters to the 6 currencies, runs data-quality checks, upserts into the mart fact tables |

![DAG graph](docs/01-airflow-dag-graph.png)

## Data model

BNM publishes a **wide** table: one row per date and rate type (`buying`, `selling`, `middle`) with one column per currency. The pipeline reshapes it into a simple analytical model.

| Layer | Table | Description |
|---|---|---|
| raw | `raw.bnm_exchange_rates` | Faithful copy of the wide snapshot (all currency columns), key `(rate_date, rate_type)` |
| mart | `mart.dim_currency` | Currency code, name and quote unit |
| mart | `mart.fact_buying_rate` | `rate_date`, `currency_code`, `rate` |
| mart | `mart.fact_selling_rate` | same shape |
| mart | `mart.fact_middle_rate` | same shape |
| mart | `mart.v_exchange_rates` | View joining the three facts with the currency name, ready for BI tools |

Rates are MYR per 1 unit of foreign currency. Sample from the view:

| rate_date | currency_code | currency_name | buying_rate | selling_rate | middle_rate |
|---|---|---|---|---|---|
| 2026-12-01 | USD | US Dollar | 4.123000 | 4.127000 | 4.125000 |
| 2026-12-01 | SGD | Singapore Dollar | 3.193900 | 3.197700 | 3.195800 |
| 2026-12-01 | JPY | Japanese Yen | 0.025830 | 0.025862 | 0.025846 |

![Query result](docs/05-postgres-query.png)

## Results

The DAG has run successfully end to end, with all four tasks green in every run (run durations between 6 and 14 seconds).

![Run summary](docs/02-airflow-run-summary.png)

![DAGs list](docs/03-airflow-dags-list.png)

The event log shows the tasks executing in order for a scheduled run:

![Event log](docs/04-airflow-event-log.png)

## Design decisions

- **Idempotent loads.** Every load is an upsert (`INSERT ... ON CONFLICT DO UPDATE`) keyed on date, rate type and currency, so re-running a day does not create duplicates.
- **Full snapshot, rolling window.** The source file is a small full snapshot, so each run downloads all of it and keeps only the last 5 years. No incremental logic is needed at this size.
- **Raw and mart layers.** `raw` keeps the source shape for traceability; `mart` holds clean, query-friendly tables. The raw parquet snapshot is also saved to disk per run.
- **Wide to long.** The source has one column per currency. Unpivoting makes the data easy to filter, join and extend to more currencies by changing one config list.
- **Separate fact tables per rate type, plus a view.** Buying, selling and middle rates each get their own fact table. A view brings them back together for consumers. (A single fact table with three rate columns is also a valid design.)
- **Data quality checks before loading the mart.** The load fails if there are no rows, if an unexpected currency appears, if any rate is zero or negative, or if duplicate keys are found. Blank (NULL) rates are dropped.
- **Timezone-aware schedule.** The DAG runs at 21:30 Malaysia time, after BNM publishes its 09:00 rates.
- **Separate databases.** Airflow's metadata database and the data warehouse are two different Postgres containers.

## Run it yourself (GitHub Codespaces)

1. Open the repository in a **4-core** Codespace. The devcontainer installs the Python dependencies and creates the `.env` file.
2. In the terminal, go to the folder that contains `docker-compose.yml`, then start everything:
   ```bash
   docker compose up -d
   docker compose ps
   ```
3. Open port **8080** in the Ports tab and log in to Airflow (`airflow` / `airflow`, local demo credentials).
4. Switch on the `bnm_fx_daily` DAG and trigger it with the play button.
5. When all tasks are green, query the warehouse:
   ```bash
   docker compose exec warehouse-db psql -U warehouse -d warehouse \
     -c "SELECT * FROM mart.v_exchange_rates ORDER BY rate_date DESC LIMIT 10;"
   ```
6. Run the tests (optional): `python -m pytest -q tests`

Stop with `docker compose stop`. `docker compose down -v` also deletes the data.

## Project structure

```
.
├── .devcontainer/devcontainer.json   # Codespaces setup
├── docker-compose.yml                # Airflow + 2x Postgres
├── dags/bnm_fx_daily.py              # the DAG
├── include/
│   ├── etl/bnm_etl.py                # extract, transform, load, quality checks
│   └── sql/01_schema.sql             # schemas, tables, view
├── tests/test_transform.py           # unit test for the transform
└── docs/                             # screenshots
```

## Limitations and next steps

- **Not always on.** Codespaces sleeps when idle, so the 21:30 schedule only fires while it is awake. A production setup would use a VM or a managed Airflow service.
- **Demo credentials.** The passwords here are for local use only. A real deployment would use a secrets manager.
- **Possible extensions:** a BI dashboard on `mart.v_exchange_rates`, more currencies, dbt models and tests, alerting on failed runs, and CI with GitHub Actions.

## Data source

Bank Negara Malaysia open data, daily 09:00 exchange rates: https://data.bnm.gov.my. Please check BNM's terms of use before reusing the data.
