-- KafkaEngine: читает CDC-события из топика crm.public.crm_clients
-- Debezium с ExtractNewRecordState SMT отдаёт плоский JSON.
-- DATE-поля Postgres Debezium кодирует как Int32 (дней с epoch).
CREATE TABLE IF NOT EXISTS crm_kafka (
    username         String,
    first_name       Nullable(String),
    last_name        Nullable(String),
    email            Nullable(String),
    prosthesis_model Nullable(String),
    purchase_date    Nullable(Int32),
    warranty_until   Nullable(Int32),
    `__op`           Nullable(String),
    `__ts_ms`        Nullable(Int64),
    `__deleted`      Nullable(String)
) ENGINE = Kafka
SETTINGS
    kafka_broker_list          = 'kafka:9092',
    kafka_topic_list           = 'crm.public.crm_clients',
    kafka_group_name           = 'clickhouse-crm',
    kafka_format               = 'JSONEachRow',
    kafka_skip_broken_messages = 10;

-- Хранилище актуальных данных CRM-клиентов
CREATE TABLE IF NOT EXISTS crm_clients (
    username         String,
    first_name       String,
    last_name        String,
    email            String,
    prosthesis_model String,
    purchase_date    Date,
    warranty_until   Date,
    updated_at       DateTime
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY username;

-- MaterializedView: перекладывает события из Kafka в crm_clients
CREATE MATERIALIZED VIEW IF NOT EXISTS crm_clients_mv TO crm_clients AS
SELECT
    username,
    ifNull(first_name, '')       AS first_name,
    ifNull(last_name, '')        AS last_name,
    ifNull(email, '')            AS email,
    ifNull(prosthesis_model, '') AS prosthesis_model,
    toDate(ifNull(purchase_date, 0))  AS purchase_date,
    toDate(ifNull(warranty_until, 0)) AS warranty_until,
    fromUnixTimestamp64Milli(ifNull(`__ts_ms`, 0)) AS updated_at
FROM crm_kafka
WHERE ifNull(`__deleted`, 'false') != 'true';

-- Агрегированная телеметрия (пишет Airflow)
CREATE TABLE IF NOT EXISTS telemetry_daily (
    report_date         Date,
    username            String,
    total_movements     UInt32,
    avg_battery_level   Float64,
    avg_load_kg         Float64,
    total_usage_minutes Float64,
    generated_at        DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(generated_at)
ORDER BY (username, report_date);

-- Витрина: объединяет CRM-данные с последней телеметрией
CREATE VIEW IF NOT EXISTS user_reports_vitrina AS
SELECT
    t.report_date,
    c.username,
    c.first_name,
    c.last_name,
    c.email,
    c.prosthesis_model,
    c.purchase_date,
    c.warranty_until,
    t.total_movements,
    t.avg_battery_level,
    t.avg_load_kg,
    t.total_usage_minutes,
    t.generated_at
FROM (SELECT * FROM crm_clients FINAL) AS c
INNER JOIN (
    SELECT *
    FROM telemetry_daily FINAL
    WHERE (username, report_date) IN (
        SELECT username, max(report_date)
        FROM telemetry_daily
        GROUP BY username
    )
) AS t ON c.username = t.username;