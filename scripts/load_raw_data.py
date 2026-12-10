"""Load the raw EV population CSV into the local PostgreSQL table."""

import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "electric_vehicle_population_raw.csv"
POSTGRES_URL = os.getenv(
    "POSTGRES_URL",
    "postgresql+psycopg2://airflow:airflow@localhost:5433/airflow",
)
TABLE_NAME = "table_m3"


def main() -> None:
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"Raw dataset not found: {CSV_PATH}")

    engine = create_engine(POSTGRES_URL)
    df = pd.read_csv(
        CSV_PATH,
        dtype={"Postal Code": "string", "2020 GEOID": "string"},
        low_memory=False,
    )

    integer_columns = [
        "Model Year", "Electric Range", "Legislative District", "DOL Vehicle ID"
    ]
    for column in integer_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce").astype("Int64")

    with engine.begin() as connection:
        existing = connection.execute(
            text(f"SELECT COUNT(*) FROM {TABLE_NAME}")
        ).scalar_one()

    if existing:
        raise RuntimeError(
            f"Table {TABLE_NAME} already contains {existing:,} rows. "
            "To avoid duplicate primary keys, empty/recreate the table before reloading."
        )

    df.to_sql(TABLE_NAME, engine, if_exists="append", index=False, chunksize=5000)
    with engine.connect() as connection:
        count = connection.execute(
            text(f"SELECT COUNT(*) FROM {TABLE_NAME}")
        ).scalar_one()
    print(f"Loaded {count:,} rows into {TABLE_NAME}.")
    engine.dispose()


if __name__ == "__main__":
    main()
