"""
DAG для ETL-процесса сервиса отчётности BionicPRO.

Расписание: каждый час.
Шаги:
  1. extract_crm       - читает клиентские данные из CRM DB
  2. extract_telemetry - читает телеметрию из Telemetry DB
  3. load_to_olap      - объединяет и записывает витрину в OLAP DB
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

log = logging.getLogger(__name__)

CRM_CONN = dict(
    host=os.getenv("CRM_DB_HOST", "crm-db"),
    port=int(os.getenv("CRM_DB_PORT", "5432")),
    dbname=os.getenv("CRM_DB_NAME", "crm"),
    user=os.getenv("CRM_DB_USER", "crm_user"),
    password=os.getenv("CRM_DB_PASSWORD", "crm_password"),
)
TEL_CONN = dict(
    host=os.getenv("TELEMETRY_DB_HOST", "bionicpro-db"),
    port=int(os.getenv("TELEMETRY_DB_PORT", "5432")),
    dbname=os.getenv("TELEMETRY_DB_NAME", "bionicpro"),
    user=os.getenv("TELEMETRY_DB_USER", "bionicpro_user"),
    password=os.getenv("TELEMETRY_DB_PASSWORD", "bionicpro_password"),
)
OLAP_CONN = dict(
    host=os.getenv("OLAP_DB_HOST", "olap-db"),
    port=int(os.getenv("OLAP_DB_PORT", "5432")),
    dbname=os.getenv("OLAP_DB_NAME", "olap"),
    user=os.getenv("OLAP_DB_USER", "olap_user"),
    password=os.getenv("OLAP_DB_PASSWORD", "olap_password"),
)


def _ensure_crm_schema():
    conn = psycopg2.connect(**CRM_CONN)
    with conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS crm_clients (
                username        VARCHAR(255) PRIMARY KEY,
                first_name      VARCHAR(255),
                last_name       VARCHAR(255),
                email           VARCHAR(255),
                prosthesis_model VARCHAR(255),
                purchase_date   DATE,
                warranty_until  DATE
            )
        """)
        cur.execute("SELECT COUNT(*) FROM crm_clients")
        if cur.fetchone()[0] == 0:
            cur.execute("""
                INSERT INTO crm_clients VALUES
                  ('user1', 'User', 'One', 'user1@example.com', 'BionicArm Pro X1', '2023-06-15', '2026-06-15'),
                  ('user2', 'User', 'Two', 'user2@example.com', 'BionicHand Lite',  '2024-01-20', '2027-01-20')
                ON CONFLICT DO NOTHING
            """)
    conn.close()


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


def _ensure_olap_schema():
    conn = psycopg2.connect(**OLAP_CONN)
    with conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_reports (
                report_date         DATE NOT NULL,
                username            VARCHAR(255) NOT NULL,
                first_name          VARCHAR(255),
                last_name           VARCHAR(255),
                email               VARCHAR(255),
                prosthesis_model    VARCHAR(255),
                purchase_date       DATE,
                warranty_until      DATE,
                total_movements     INT,
                avg_battery_level   FLOAT,
                avg_load_kg         FLOAT,
                total_usage_minutes FLOAT,
                generated_at        TIMESTAMP DEFAULT NOW(),
                PRIMARY KEY (report_date, username)
            )
        """)
    conn.close()


def extract_crm(**ctx):
    _ensure_crm_schema()
    conn = psycopg2.connect(**CRM_CONN)
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM crm_clients")
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    ctx["ti"].xcom_push(key="crm_data", value=rows)
    log.info("CRM: extracted %d clients", len(rows))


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


def load_to_olap(**ctx):
    _ensure_olap_schema()
    ti = ctx["ti"]
    crm_rows = ti.xcom_pull(key="crm_data", task_ids="extract_crm") or []
    tel_rows = ti.xcom_pull(key="telemetry_data", task_ids="extract_telemetry") or []

    crm_by_user = {r["username"]: r for r in crm_rows}
    tel_by_user = {r["username"]: r for r in tel_rows}

    all_users = set(crm_by_user) | set(tel_by_user)
    report_date = ctx["ds"]  # YYYY-MM-DD from Airflow execution date

    conn = psycopg2.connect(**OLAP_CONN)
    with conn, conn.cursor() as cur:
        for username in all_users:
            crm = crm_by_user.get(username, {})
            tel = tel_by_user.get(username, {})
            cur.execute("""
                INSERT INTO user_reports (
                    report_date, username,
                    first_name, last_name, email,
                    prosthesis_model, purchase_date, warranty_until,
                    total_movements, avg_battery_level, avg_load_kg, total_usage_minutes,
                    generated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (report_date, username) DO UPDATE SET
                    first_name          = EXCLUDED.first_name,
                    last_name           = EXCLUDED.last_name,
                    email               = EXCLUDED.email,
                    prosthesis_model    = EXCLUDED.prosthesis_model,
                    purchase_date       = EXCLUDED.purchase_date,
                    warranty_until      = EXCLUDED.warranty_until,
                    total_movements     = EXCLUDED.total_movements,
                    avg_battery_level   = EXCLUDED.avg_battery_level,
                    avg_load_kg         = EXCLUDED.avg_load_kg,
                    total_usage_minutes = EXCLUDED.total_usage_minutes,
                    generated_at        = NOW()
            """, (
                report_date, username,
                crm.get("first_name"), crm.get("last_name"), crm.get("email"),
                crm.get("prosthesis_model"), crm.get("purchase_date"), crm.get("warranty_until"),
                tel.get("total_movements", 0),
                float(tel.get("avg_battery_level") or 0),
                float(tel.get("avg_load_kg") or 0),
                float(tel.get("total_usage_minutes") or 0),
            ))
    conn.close()
    log.info("OLAP: loaded report for %d users on %s", len(all_users), report_date)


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
    description="ETL: CRM + Telemetry -> OLAP user_reports",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["bionicpro", "reports"],
) as dag:

    t_crm = PythonOperator(
        task_id="extract_crm",
        python_callable=extract_crm,
    )

    t_tel = PythonOperator(
        task_id="extract_telemetry",
        python_callable=extract_telemetry,
    )

    t_load = PythonOperator(
        task_id="load_to_olap",
        python_callable=load_to_olap,
    )

    t_invalidate = PythonOperator(
        task_id="invalidate_s3_cache",
        python_callable=invalidate_s3_cache,
    )

    [t_crm, t_tel] >> t_load >> t_invalidate

