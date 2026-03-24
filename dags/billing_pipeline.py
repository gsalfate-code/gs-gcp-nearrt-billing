from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.email import send_email

EMAILS     = ["gsalfate.gcp@gmail.com", "gsalfate.code@gmail.com"]
PROJECT_ID = "gs-nearrt-billing-490105"

SILVER_SQL = """
CREATE OR REPLACE VIEW `gs-nearrt-billing-490105.silver.stg_cdr` AS
WITH source AS (
    SELECT * FROM `gs-nearrt-billing-490105.bronze.cdr_raw`
),
cleaned AS (
    SELECT
        record_sequence_number,
        CAST(record_opening_time AS TIMESTAMP)              AS record_opening_time,
        TRIM(calling_party_number)                          AS calling_party_number,
        TRIM(called_party_number)                           AS called_party_number,
        UPPER(TRIM(customer_segment))                       AS customer_segment,
        UPPER(TRIM(subscription_type))                      AS subscription_type,
        UPPER(TRIM(record_type))                            AS record_type,
        UPPER(TRIM(call_direction))                         AS call_direction,
        UPPER(TRIM(network_type))                           AS network_type,
        TRIM(serving_location)                              AS serving_location,
        CAST(cell_latitude AS FLOAT64)                      AS cell_latitude,
        CAST(cell_longitude AS FLOAT64)                     AS cell_longitude,
        TRIM(destination_location)                          AS destination_location,
        TRIM(destination_region)                            AS destination_region,
        UPPER(TRIM(destination_country_code))               AS destination_country_code,
        CAST(call_duration AS INT64)                        AS call_duration,
        CAST(data_volume_mb AS FLOAT64)                     AS data_volume_mb,
        ROUND(CAST(data_volume_mb AS FLOAT64) / 1024, 4)   AS data_volume_gb,
        CAST(charge_amount AS INT64)                        AS charge_amount,
        CAST(account_balance_before AS INT64)               AS account_balance_before,
        CAST(account_balance_after AS INT64)                AS account_balance_after,
        CAST(data_bundle_remaining AS FLOAT64)              AS data_bundle_remaining,
        UPPER(TRIM(billing_alert_code))                     AS billing_alert_code,
        UPPER(TRIM(radio_access_technology))                AS radio_access_technology
    FROM source
    WHERE record_opening_time IS NOT NULL
      AND calling_party_number IS NOT NULL
      AND record_type IS NOT NULL
)
SELECT * FROM cleaned
"""

DIM_CUSTOMER_SQL = """
CREATE OR REPLACE TABLE `gs-nearrt-billing-490105.gold.dim_customer` AS
WITH customers AS (
    SELECT DISTINCT
        calling_party_number,
        customer_segment,
        subscription_type
    FROM `gs-nearrt-billing-490105.silver.stg_cdr`
    WHERE call_direction = 'ORIGINATING'
)
SELECT
    ROW_NUMBER() OVER (ORDER BY calling_party_number) AS id_customer,
    calling_party_number,
    customer_segment,
    subscription_type
FROM customers
"""

DIM_DATE_SQL = """
CREATE OR REPLACE TABLE `gs-nearrt-billing-490105.gold.dim_date` AS
WITH dates AS (
    SELECT DISTINCT record_opening_time
    FROM `gs-nearrt-billing-490105.silver.stg_cdr`
    WHERE record_opening_time IS NOT NULL
)
SELECT
    CAST(FORMAT_TIMESTAMP('%Y%m%d%H%M', record_opening_time) AS INT64)  AS id_date,
    record_opening_time                                                  AS full_datetime,
    DATE(record_opening_time)                                            AS date,
    EXTRACT(YEAR    FROM record_opening_time)                            AS year,
    EXTRACT(MONTH   FROM record_opening_time)                            AS month,
    EXTRACT(DAY     FROM record_opening_time)                            AS day,
    EXTRACT(HOUR    FROM record_opening_time)                            AS hour,
    EXTRACT(MINUTE  FROM record_opening_time)                            AS minute,
    FORMAT_TIMESTAMP('%A', record_opening_time)                          AS day_of_week,
    CASE
        WHEN EXTRACT(HOUR FROM record_opening_time) BETWEEN 8 AND 19
        AND FORMAT_TIMESTAMP('%A', record_opening_time) != 'Sunday'
        THEN TRUE ELSE FALSE
    END                                                                  AS is_business_hour,
    CASE
        WHEN EXTRACT(HOUR FROM record_opening_time) BETWEEN 0  AND 5  THEN 'Dawn'
        WHEN EXTRACT(HOUR FROM record_opening_time) BETWEEN 6  AND 11 THEN 'Morning'
        WHEN EXTRACT(HOUR FROM record_opening_time) BETWEEN 12 AND 17 THEN 'Afternoon'
        WHEN EXTRACT(HOUR FROM record_opening_time) BETWEEN 18 AND 23 THEN 'Night'
    END                                                                  AS traffic_band
FROM dates
"""

DIM_LOCATION_SQL = """
CREATE OR REPLACE TABLE `gs-nearrt-billing-490105.gold.dim_location` AS
WITH locations AS (
    SELECT DISTINCT
        serving_location,
        cell_latitude,
        cell_longitude,
        destination_location,
        destination_region,
        destination_country_code
    FROM `gs-nearrt-billing-490105.silver.stg_cdr`
)
SELECT
    ROW_NUMBER() OVER (ORDER BY serving_location, destination_country_code) AS id_location,
    serving_location,
    cell_latitude,
    cell_longitude,
    destination_location,
    destination_region,
    destination_country_code,
    CASE WHEN destination_country_code != 'CL' THEN TRUE ELSE FALSE END     AS is_international
FROM locations
"""

DIM_NETWORK_SQL = """
CREATE OR REPLACE TABLE `gs-nearrt-billing-490105.gold.dim_network` AS
WITH networks AS (
    SELECT DISTINCT
        record_type,
        call_direction,
        network_type
    FROM `gs-nearrt-billing-490105.silver.stg_cdr`
)
SELECT
    ROW_NUMBER() OVER (ORDER BY record_type, call_direction, network_type) AS id_network,
    record_type,
    call_direction,
    network_type
FROM networks
"""

FCT_CDR_SQL = """
CREATE OR REPLACE TABLE `gs-nearrt-billing-490105.gold.fct_cdr`
PARTITION BY event_date AS
SELECT
    dc.id_customer,
    dd.id_date,
    dl.id_location,
    dn.id_network,
    DATE(s.record_opening_time)                                         AS event_date,
    s.charge_amount,
    s.call_duration,
    s.data_volume_mb,
    s.data_volume_gb,
    s.account_balance_before,
    s.account_balance_after,
    s.data_bundle_remaining,
    CASE WHEN s.billing_alert_code IS NOT NULL THEN TRUE ELSE FALSE END AS has_alert,
    s.billing_alert_code,
    s.radio_access_technology
FROM `gs-nearrt-billing-490105.silver.stg_cdr` s
LEFT JOIN `gs-nearrt-billing-490105.gold.dim_customer` dc
    ON s.calling_party_number = dc.calling_party_number
    AND s.call_direction = 'ORIGINATING'
LEFT JOIN `gs-nearrt-billing-490105.gold.dim_date` dd
    ON CAST(FORMAT_TIMESTAMP('%Y%m%d%H%M', TIMESTAMP_TRUNC(s.record_opening_time, MINUTE)) AS INT64) = dd.id_date
LEFT JOIN `gs-nearrt-billing-490105.gold.dim_location` dl
    ON COALESCE(s.serving_location, '')          = COALESCE(dl.serving_location, '')
    AND COALESCE(s.destination_location, '')     = COALESCE(dl.destination_location, '')
    AND COALESCE(s.destination_country_code, '') = COALESCE(dl.destination_country_code, '')
LEFT JOIN `gs-nearrt-billing-490105.gold.dim_network` dn
    ON COALESCE(s.record_type, '')               = COALESCE(dn.record_type, '')
    AND COALESCE(s.call_direction, '')           = COALESCE(dn.call_direction, '')
    AND COALESCE(s.network_type, '')             = COALESCE(dn.network_type, '')
"""

def notify_success(context):
    send_email(
        to=EMAILS,
        subject=f"[OK] billing_pipeline — {context['execution_date'].strftime('%Y-%m-%d %H:%M')} CLT",
        html_content=f"""
        <h3>Pipeline completado exitosamente</h3>
        <p><b>DAG:</b> {context['dag'].dag_id}</p>
        <p><b>Ejecución:</b> {context['execution_date']}</p>
        """,
    )

def notify_failure(context):
    send_email(
        to=EMAILS,
        subject=f"[FAILED] billing_pipeline — tarea {context['task_instance'].task_id}",
        html_content=f"""
        <h3>Pipeline falló</h3>
        <p><b>DAG:</b> {context['dag'].dag_id}</p>
        <p><b>Tarea:</b> {context['task_instance'].task_id}</p>
        <p><b>Error:</b> {context.get('exception', 'No exception info')}</p>
        """,
    )

default_args = {
    "owner":            "gs-nearrt-billing",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=2),
    "email":            EMAILS,
    "email_on_failure": True,
    "email_on_retry":   False,
}

with DAG(
    dag_id="billing_pipeline",
    default_args=default_args,
    description="Near real-time billing CDR pipeline — simulator → silver → gold",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2026, 3, 21),
    catchup=False,
    tags=["billing", "nearrt", "cdr"],
    on_success_callback=notify_success,
    on_failure_callback=notify_failure,
) as dag:

    run_simulator = BashOperator(
        task_id="run_simulator",
        bash_command="python3 /home/airflow/gcs/dags/cdr_simulator.py",
    )

    run_silver = BigQueryInsertJobOperator(
        task_id="run_silver",
        configuration={"query": {"query": SILVER_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_dim_customer = BigQueryInsertJobOperator(
        task_id="run_dim_customer",
        configuration={"query": {"query": DIM_CUSTOMER_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_dim_date = BigQueryInsertJobOperator(
        task_id="run_dim_date",
        configuration={"query": {"query": DIM_DATE_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_dim_location = BigQueryInsertJobOperator(
        task_id="run_dim_location",
        configuration={"query": {"query": DIM_LOCATION_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_dim_network = BigQueryInsertJobOperator(
        task_id="run_dim_network",
        configuration={"query": {"query": DIM_NETWORK_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_fct_cdr = BigQueryInsertJobOperator(
        task_id="run_fct_cdr",
        configuration={"query": {"query": FCT_CDR_SQL, "useLegacySql": False}},
        project_id=PROJECT_ID,
        location="us-central1",
    )

    run_simulator >> run_silver >> run_dim_customer >> run_dim_date >> run_dim_location >> run_dim_network >> run_fct_cdr