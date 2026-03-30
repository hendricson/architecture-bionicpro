"""
DAG для ETL-процесса сервиса отчётности BionicPRO.

Расписание: каждый час.
Шаги:
  1. extract_telemetry          - читает и агрегирует телеметрию из Telemetry DB
  2. load_telemetry_to_clickhouse - пишет агрегат в ClickHouse vitrina
  3. invalidate_s3_cache        - сбрасывает кэш отчётов в S3

CRM-данные поступают напрямую через CDC: Postgres -> Debezium -> Kafka -> ClickHouse KafkaEngine.
"""

import os
import logging
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras
from airflow import DAG
from airflow.operators.python import PythonOperator

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minio_user")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minio_password")
S3_BUCKET = os.getenv("S3_BUCKET", "reports")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "default")

log = logging.getLogger(__name__)

TEL_CONN = dict(
    host=os.getenv("TELEMETRY_DB_HOST", "bionicpro-db"),
    port=int(os.getenv("TELEMETRY_DB_PORT", "5432")),
    dbname=os.getenv("TELEMETRY_DB_NAME", "bionicpro"),
    user=os.getenv("TELEMETRY_DB_USER", "bionicpro_user"),
    password=os.getenv("TELEMETRY_DB_PASSWORD", "bionicpro_password"),
)


def _ensure_telemetry_schema():
    conn = psycopg2.connect(**TEL_CONN)
    with conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS telemetry_events (
                id              SERIAL PRIMARY KEY,
                username        VARCHAR(255),
                event_time      TIMESTAMP DEFAULT NOW(),
                movement_type   VARCHAR(100),
                battery_level   FLOAT,
                load_kg         FLOAT,
                duration_sec    INT
            )
        """)
        cur.execute("SELECT COUNT(*) FROM telemetry_events")
        if cur.fetchone()[0] == 0:
            cur.execute("""
                INSERT INTO telemetry_events (username, movement_type, battery_level, load_kg, duration_sec) VALUES
                  ('user1', 'grip',    87.5, 1.2, 30),
                  ('user1', 'extend',  82.0, 0.8, 15),
                  ('user1', 'grip',    75.0, 1.5, 45),
                  ('user2', 'rotate',  91.0, 0.5, 20),
                  ('user2', 'grip',    88.0, 1.1, 25)
            """)
    conn.close()


def extract_telemetry(**ctx):
    _ensure_telemetry_schema()
    conn = psycopg2.connect(**TEL_CONN)
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                username,
                COUNT(*)                        AS total_movements,
                AVG(battery_level)              AS avg_battery_level,
                AVG(load_kg)                    AS avg_load_kg,
                SUM(duration_sec) / 60.0        AS total_usage_minutes
            FROM telemetry_events
            GROUP BY username
        """)
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    ctx["ti"].xcom_push(key="telemetry_data", value=rows)
    log.info("Telemetry: aggregated %d users", len(rows))


def load_telemetry_to_clickhouse(**ctx):
    import requests as http
    ti = ctx["ti"]
    tel_rows = ti.xcom_pull(key="telemetry_data", task_ids="extract_telemetry") or []
    if not tel_rows:
        log.info("No telemetry data to load")
        return

    report_date = ctx["ds"]
    # ClickHouse HTTP interface accepts TSV или VALUES через POST
    lines = []
    for r in tel_rows:
        lines.append(
            "{report_date}\t{username}\t{total_movements}\t{avg_battery}\t{avg_load}\t{usage}".format(
                report_date=report_date,
                username=r["username"],
                total_movements=int(r.get("total_movements", 0)),
                avg_battery=float(r.get("avg_battery_level") or 0),
                avg_load=float(r.get("avg_load_kg") or 0),
                usage=float(r.get("total_usage_minutes") or 0),
            )
        )

    url = "http://{host}:{port}/".format(host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT)
    query = (
        "INSERT INTO {db}.telemetry_daily "
        "(report_date, username, total_movements, avg_battery_level, avg_load_kg, total_usage_minutes) "
        "FORMAT TabSeparated"
    ).format(db=CLICKHOUSE_DB)

    resp = http.post(url, params={"query": query}, data="\n".join(lines), timeout=30)
    resp.raise_for_status()
    log.info("ClickHouse: loaded telemetry for %d users on %s", len(lines), report_date)


def invalidate_s3_cache(**ctx):
    import boto3
    client = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )
    try:
        response = client.list_objects_v2(Bucket=S3_BUCKET)
        objects = [o for o in response.get("Contents", []) if o["Key"].endswith("/latest.json")]
        for obj in objects:
            client.delete_object(Bucket=S3_BUCKET, Key=obj["Key"])
            log.info("Deleted S3 cache: %s", obj["Key"])
        log.info("S3 cache invalidated: %d objects removed", len(objects))
    except Exception as e:
        log.warning("S3 cache invalidation failed: %s", e)


default_args = {
    "owner": "bionicpro",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="bionicpro_reports_etl",
    default_args=default_args,
    description="ETL: Telemetry -> ClickHouse (CRM идёт через CDC Debezium->Kafka->ClickHouse)",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["bionicpro", "reports"],
) as dag:

    t_tel = PythonOperator(
        task_id="extract_telemetry",
        python_callable=extract_telemetry,
    )

    t_load = PythonOperator(
        task_id="load_telemetry_to_clickhouse",
        python_callable=load_telemetry_to_clickhouse,
    )

    t_invalidate = PythonOperator(
        task_id="invalidate_s3_cache",
        python_callable=invalidate_s3_cache,
    )

    t_tel >> t_load >> t_invalidate