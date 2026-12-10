# Electric Vehicle Population ETL Pipeline — Washington State

**Author:** Abdurrahman Assegaf  
**Focus:** Data Engineering · ETL Orchestration · Data Quality · Search Analytics

## Overview

This project builds a batch ETL workflow for Washington State electric-vehicle registration data. Raw records are stored in PostgreSQL, extracted and cleaned through an Apache Airflow DAG, validated with Great Expectations, and indexed in Elasticsearch for exploration in Kibana.

The analytical scenario is to help an infrastructure-planning team understand where registered electric vehicles are concentrated and which vehicle categories are most common. The dashboard screenshots and insights are available in `images/`.

## Architecture

```text
Washington EV Population CSV
            |
            v
       PostgreSQL
            |
            v
      Apache Airflow
       /     |     \
    Fetch  Clean  Index
            |       |
            v       v
        Clean CSV  Elasticsearch
                       |
                       v
                     Kibana
```

The DAG contains three sequential tasks: `fetch_from_postgresql`, `data_cleaning`, and `post_to_elasticsearch`. Elasticsearch bulk indexing uses `dol_vehicle_id` as the document ID, making repeated runs idempotent for the same vehicle identifier. The `location` field is mapped as `geo_point` for geographic exploration.

## Dataset

- **Source:** [Electric Vehicle Population Data — Washington State Department of Licensing](https://data.wa.gov/Transportation/Electric-Vehicle-Population-Data/f6w7-q2d2)
- **Size:** 304,258 rows and 16 columns.
- **Raw data:** no duplicate rows were reported in the source snapshot.
- **Missing values:** include `Legislative District`, `Vehicle Location`, `County`, `City`, `Postal Code`, `Electric Utility`, `2020 GEOID`, and `Electric Range`.
- **Important interpretation:** a zero value in `Electric Range` can mean the range was not reported for that record; it should not automatically be interpreted as a vehicle with zero driving range.

## Data Processing and Quality Checks

1. Load the source CSV into PostgreSQL without changing the original column names.
2. Extract the table with the Airflow DAG.
3. Remove duplicate records, normalise column names, and handle missing values.
4. Export the cleaned data to CSV and index it in Elasticsearch.
5. Validate the cleaned data with seven Great Expectations checks. The recorded notebook results show all seven checks as successful.

The checks cover unique vehicle IDs, numeric ranges, allowed categories, data types, VIN length, state-code format, and the mean electric range.

## Schedule

The DAG is configured for Saturdays at **09:10, 09:20, and 09:30 Asia/Jakarta time**, beginning on 1 November 2024. Historical runs are not backfilled automatically (`catchup=False`).

## Technology Stack

- Python and pandas
- PostgreSQL and SQLAlchemy
- Apache Airflow
- Great Expectations
- Elasticsearch and Kibana
- Docker Compose

## Repository Contents

- `electric_vehicle_etl_dag.py` — Airflow DAG and ETL task definitions.
- `electric_vehicle_data_validation.ipynb` — Great Expectations validation notebook.
- `electric_vehicle_population_raw.csv` — raw source snapshot.
- `electric_vehicle_population_clean.csv` — cleaned dataset.
- `sql/schema.sql` — PostgreSQL table definition.
- `scripts/load_raw_data.py` — helper to load the raw CSV into PostgreSQL.
- `docker-compose.yaml` — local PostgreSQL, Airflow, Elasticsearch, and Kibana services.
- `airflow_dag_graph.png` — DAG graph capture.
- `images/` — Kibana dashboard and insight screenshots.
- `technical_notes.txt` — supplementary notes on database and data-processing concepts.

## Run Locally

### Prerequisites

- Docker Engine/Desktop with Docker Compose v2.
- At least 6 GB of memory allocated to Docker is recommended for the full stack.
- Python 3.9+ on the host for loading the CSV and running the validation notebook.

### 1. Start the services

On Linux, create the Airflow UID file and runtime folders first:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
mkdir -p data logs
```

On macOS or Windows with Docker Desktop, create the runtime folders:

```bash
mkdir -p data logs
```

Then initialise and start the stack:

```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```

### 2. Create the PostgreSQL table and load the raw records

```bash
docker compose exec -T postgres psql -U airflow -d airflow < sql/schema.sql
python -m pip install pandas sqlalchemy psycopg2-binary
python scripts/load_raw_data.py
```

The loader checks whether `table_m3` already contains rows before inserting, to reduce the chance of duplicate primary-key errors. The source snapshot contains 304,258 records.

### 3. Trigger the ETL DAG

```bash
docker compose exec airflow-scheduler airflow dags unpause electric_vehicle_etl_dag
docker compose exec airflow-scheduler airflow dags trigger electric_vehicle_etl_dag
```

Open the Airflow UI at `http://localhost:8080` to inspect task status and logs.

### 4. Explore the Elasticsearch index

Open Kibana at `http://localhost:5601`. The DAG writes to the `table_m3` index. Create a Kibana data view for `table_m3` and use the screenshots in `images/` as a reference for the completed exploration.

### 5. Run data validation

```bash
python -m pip install -r requirements.txt
jupyter notebook electric_vehicle_data_validation.ipynb
```

Run the notebook from the project root so the cleaned CSV path resolves.

## Stop the Services

```bash
docker compose stop       # stop containers and keep data volumes
docker compose down       # remove containers and keep volumes
docker compose down -v    # remove containers and volumes; deletes stored database/index data
```

Use `docker compose down -v` only when you intentionally want to delete the local PostgreSQL and Elasticsearch volumes. Do not expose the default local-development credentials or service ports to a public network.

## Dashboard Preview

### Objective

![Dashboard objective](images/introduction%20%26%20objective.png)

### Airflow orchestration

![Airflow DAG graph](airflow_dag_graph.png)

### Visualisations and insights

![Visualisation 1](images/plot%20%26%20insight%2001.png)
![Visualisation 2](images/plot%20%26%20insight%2002.png)
![Visualisation 3](images/plot%20%26%20insight%2003.png)
![Visualisation 4](images/plot%20%26%20insight%2004.png)
![Visualisation 5](images/plot%20%26%20insight%2005.png)
![Visualisation 6](images/plot%20%26%20insight%2006.png)

### Conclusion

![Dashboard conclusion](images/conclusion.png)

## Notes and Limitations

This is a local demonstration pipeline. The compose file uses development credentials and single-node Elasticsearch settings; secure authentication, secrets management, persistent production orchestration, alerting, and resource sizing would be required before production use. The dataset is a public registration snapshot, so its coverage and update frequency should be considered when drawing infrastructure-investment conclusions.
