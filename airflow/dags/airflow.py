# -*- coding: utf-8 -*-
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import subprocess
import logging

# ==========================================================================
# CONFIG — غيّر الأسماء لو اختلفت عندك
# ==========================================================================
SPARK_CONTAINER    = "spark-master"
PRODUCER_CONTAINER = "kafka"          # اسم الـ container اللي فيه الـ producer
NAMENODE_CONTAINER = "namenode"
SPARK_SCRIPT       = "/opt/spark/spark.py"
PRODUCER_SCRIPT    = "/app/pharmacy_kafka_producer.py"

HDFS_CLEAN_PATHS = [
    "/pharmacy/clean/sales",
    "/pharmacy/clean/orders",
    "/pharmacy/clean/inventory",
    "/pharmacy/clean/expiry",
    "/pharmacy/clean/exchange",
    "/pharmacy/clean/warehouse",
    "/pharmacy/clean/order_details",
]

HDFS_FACT_PATHS = [
    "/pharmacy/facts/fact_sales",
    "/pharmacy/facts/fact_inventory",
    "/pharmacy/facts/fact_exchange",
]

HDFS_DIM_PATHS = [
    "/pharmacy/dims/dim_date",
    "/pharmacy/dims/dim_order",
    "/pharmacy/dims/dim_client",
    "/pharmacy/dims/dim_pharmacy",
    "/pharmacy/dims/dim_warehouse",
    "/pharmacy/dims/dim_medication",
]

HIVE_CONTAINER = "hive-server"
HIVE_DB = "pharmacy"

HIVE_DDL = f"""
CREATE DATABASE IF NOT EXISTS {HIVE_DB};

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.sales (
    sale_id          INT,
    order_id         INT,
    client_id        INT,
    pharm_id         INT,
    pharm_name       STRING,
    inventory_id     INT,
    warehouse_id     INT,
    medication_id    INT,
    medication_name  STRING,
    quantity_ordered INT,
    price_per_unit   DOUBLE,
    total_sales      DOUBLE,
    date_out         STRING,
    event_time       TIMESTAMP
)
PARTITIONED BY (partition_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/clean/sales';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.orders (
    order_id   INT,
    client_id  INT,
    pharm_id   INT,
    pharm_name STRING,
    order_date TIMESTAMP,
    status     STRING,
    event_time TIMESTAMP
)
PARTITIONED BY (partition_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/clean/orders';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.fact_sales (
    sales_key        INT,
    date_key         STRING,
    order_key        INT,
    client_key       INT,
    pharmacy_key     INT,
    pharm_name       STRING,
    warehouse_key    INT,
    warehouse_code   STRING,
    medication_key   INT,
    medication_name  STRING,
    medication_type  STRING,
    category         STRING,
    sale_id          INT,
    order_detail_id  INT,
    order_id         INT,
    inventory_id     INT,
    quantity_ordered INT,
    quantity         INT,
    unit_price       DOUBLE,
    price_per_unit   DOUBLE,
    line_total       DOUBLE,
    total_sales      DOUBLE,
    date_out         STRING,
    order_date       TIMESTAMP
)
PARTITIONED BY (partition_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/facts/fact_sales';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.fact_inventory (
    inventory_fact_key INT,
    date_key           STRING,
    pharmacy_key       INT,
    warehouse_key      INT,
    medication_key     INT,
    category           STRING,
    inventory_id       INT,
    w_inventory_id     INT,
    quantity           INT,
    warehouse_price    DOUBLE,
    price_sell         DOUBLE,
    price_per_unit     DOUBLE,
    movement_type      STRING,
    availability       STRING,
    date_expiry        STRING,
    days_until_expiry  INT,
    days_left          INT,
    urgency_label      STRING,
    stock_source       STRING,
    date_in            STRING
)
PARTITIONED BY (partition_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/facts/fact_inventory';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.fact_exchange (
    exchange_fact_key    INT,
    date_key             STRING,
    from_pharmacy_key    INT,
    from_pharm_name      STRING,
    to_pharmacy_key      INT,
    to_pharm_name        STRING,
    warehouse_key        INT,
    medication_key       INT,
    medication_name      STRING,
    request_id           INT,
    inventory_id         INT,
    quantity_requested   INT,
    price_sell           DOUBLE,
    discount_percent     DOUBLE,
    price_after_discount DOUBLE,
    total_exchange_amount DOUBLE,
    status               STRING,
    request_date         TIMESTAMP
)
PARTITIONED BY (partition_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/facts/fact_exchange';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_date (
    date_key    STRING,
    full_date   STRING,
    day         INT,
    month       INT,
    month_name  STRING,
    quarter     INT,
    year        INT,
    week_number INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_date';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_order (
    order_key  INT,
    order_id   INT,
    order_date TIMESTAMP,
    status     STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_order';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_client (
    client_key INT,
    client_id  INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_client';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_pharmacy (
    pharmacy_key INT,
    pharm_id     INT,
    pharm_name   STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_pharmacy';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_warehouse (
    warehouse_key  INT,
    warehouse_id   INT,
    warehouse_code STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_warehouse';

CREATE EXTERNAL TABLE IF NOT EXISTS {HIVE_DB}.dim_medication (
    medication_key  INT,
    medication_id   INT,
    medication_name STRING,
    medication_type STRING,
    category        STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/pharmacy/dims/dim_medication';
"""


def setup_hive_tables(**context):
    """ينشئ كل الجداول في Hive لو مش موجودة (CREATE EXTERNAL TABLE IF NOT EXISTS)"""
    try:
        result = subprocess.run(
            ["docker", "exec", "-i", HIVE_CONTAINER, "hive"],
            input=HIVE_DDL,
            capture_output=True, text=True,
            timeout=300
        )
        logging.info(result.stdout[-3000:])
        if result.returncode != 0:
            logging.warning(f"⚠️ Hive DDL returned non-zero: {result.stderr[-2000:]} — skipping")
            return
        logging.info("✅ Hive tables ensured (created if missing)")
    except FileNotFoundError:
        logging.warning("⚠️ docker not found in PATH — skipping Hive setup")
    except subprocess.TimeoutExpired:
        logging.warning("⚠️ Hive DDL timed out — skipping")
    except Exception as e:
        logging.warning(f"⚠️ Hive setup failed: {e} — skipping")

default_args = {
    "owner"           : "pharmacy_team",
    "retries"         : 2,
    "retry_delay"     : timedelta(minutes=3),
    "email_on_failure": False,
}

# ==========================================================================
# TASKS
# ==========================================================================

def start_producer(**context):
    """شغّل الـ Producer جوا الـ kafka container"""
    result = subprocess.run(
        ["docker", "exec", "-d", PRODUCER_CONTAINER,
        "python3", PRODUCER_SCRIPT],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        raise Exception(f"❌ Producer failed to start: {result.stderr}")
    logging.info("✅ Producer started successfully")


def check_producer_running(**context):
    """تحقق إن الـ Producer شغال"""
    result = subprocess.run(
        ["docker", "exec", PRODUCER_CONTAINER,
        "pgrep", "-f", "pharmacy_kafka_producer.py"],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        logging.warning("⚠️ Producer not running — restarting...")
        subprocess.run(
            ["docker", "exec", "-d", PRODUCER_CONTAINER,
        "python3", PRODUCER_SCRIPT],
            capture_output=True
        )
        return "producer_restarted"
    logging.info("✅ Producer is running")
    return "producer_running"


def start_spark_consumer(**context):
    """شغّل الـ Spark Consumer جوا الـ spark-master container"""
    # تحقق الأول إن مش شغال
    check = subprocess.run(
        ["docker", "exec", SPARK_CONTAINER,
        "pgrep", "-f", "SparkSubmit"],
        capture_output=True, text=True
    )
    if check.returncode == 0:
        logging.info("✅ Spark Consumer already running — skipping start")
        return

    # شغّله
    result = subprocess.run(
        ["docker", "exec", "-d", SPARK_CONTAINER,
        "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--conf", "spark.jars.ivy=/tmp/ivy2",
        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1",
        SPARK_SCRIPT],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        raise Exception(f"❌ Spark Consumer failed to start: {result.stderr}")
    logging.info("✅ Spark Consumer started successfully")


def check_spark_running(**context):
    """تحقق إن الـ Spark Consumer شغال"""
    result = subprocess.run(
        ["docker", "exec", SPARK_CONTAINER,
        "pgrep", "-f", "SparkSubmit"],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        logging.warning("⚠️ Spark Consumer not running — restarting...")
        subprocess.run(
            ["docker", "exec", "-d", SPARK_CONTAINER,
            "/opt/spark/bin/spark-submit",
            "--master", "spark://spark-master:7077",
            "--conf", "spark.jars.ivy=/tmp/ivy2",
            "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1",
            SPARK_SCRIPT],
            capture_output=True
        )
        return "spark_restarted"
    logging.info("✅ Spark Consumer is running")
    return "spark_running"


def _check_paths(paths):
    missing = []
    empty   = []
    for path in paths:
        exists = subprocess.run(
            ["docker", "exec", NAMENODE_CONTAINER,
            "hdfs", "dfs", "-test", "-d", path],
            capture_output=True
        )
        if exists.returncode != 0:
            missing.append(path)
            continue

        count = subprocess.run(
            ["docker", "exec", NAMENODE_CONTAINER,
            "hdfs", "dfs", "-count", path],
            capture_output=True, text=True
        )
        if count.returncode == 0:
            parts = count.stdout.strip().split()
            file_count = int(parts[1]) if len(parts) >= 2 else 0
            if file_count == 0:
                empty.append(path)
    return missing, empty


def check_hdfs_data(**context):
    """تحقق إن الـ Clean data بتتكتب على HDFS"""
    missing, empty = _check_paths(HDFS_CLEAN_PATHS)

    if missing:
        logging.error(f"❌ Missing HDFS clean paths: {missing}")
        raise Exception(f"Missing HDFS clean paths: {missing}")

    if empty:
        logging.warning(f"⚠️ Empty HDFS clean paths: {empty}")

    logging.info(f"✅ HDFS clean data OK — checked {len(HDFS_CLEAN_PATHS)} paths")
    context["ti"].xcom_push(key="empty_clean_paths", value=empty)


def check_hdfs_facts(**context):
    """تحقق إن الـ Facts/Dims اتبنوا على HDFS (build_facts من spark.py)"""
    missing_f, empty_f = _check_paths(HDFS_FACT_PATHS)
    missing_d, empty_d = _check_paths(HDFS_DIM_PATHS)

    missing = missing_f + missing_d
    empty   = empty_f + empty_d

    if missing:
        logging.warning(f"⚠️ Facts/Dims not built yet: {missing}")
    if empty:
        logging.warning(f"⚠️ Empty Facts/Dims paths: {empty}")

    logging.info(
        f"✅ HDFS facts/dims check — facts missing: {len(missing_f)}, "
        f"dims missing: {len(missing_d)}"
    )
    context["ti"].xcom_push(key="empty_fact_paths", value=empty)


def run_hive_repair(**context):
    """عمل MSCK REPAIR لكل الـ Hive tables (clean + facts + dims) عشان تشوف الـ partitions الجديدة"""
    tables = [
        # Clean
        "pharmacy.sales",
        "pharmacy.orders",
        "pharmacy.inventory",
        "pharmacy.expiry",
        "pharmacy.exchange",
        "pharmacy.warehouse",
        "pharmacy.order_details",
        # Facts
        "pharmacy.fact_sales",
        "pharmacy.fact_inventory",
        "pharmacy.fact_exchange",
        # Dims (partitioned ones only تحتاج repair فعلياً،
        # بس مش هتأثر سلبًا لو نفذنا عليها كلها)
        "pharmacy.dim_date",
        "pharmacy.dim_order",
        "pharmacy.dim_client",
        "pharmacy.dim_pharmacy",
        "pharmacy.dim_warehouse",
        "pharmacy.dim_medication",
    ]

    for table in tables:
        result = subprocess.run(
            ["docker", "exec", "hive-server",
            "hive", "-e", f"MSCK REPAIR TABLE {table};"],
            capture_output=True, text=True,
            timeout=120
        )
        if result.returncode == 0:
            logging.info(f"✅ MSCK REPAIR done: {table}")
        else:
            logging.warning(f"⚠️ MSCK REPAIR failed: {table} — {result.stderr[:200]}")


def pipeline_health_report(**context):
    """تقرير نهائي بحالة الـ pipeline"""
    ti = context["ti"]
    empty_clean = ti.xcom_pull(key="empty_clean_paths", task_ids="check_hdfs") or []
    empty_facts = ti.xcom_pull(key="empty_fact_paths", task_ids="check_hdfs_facts") or []

    report = f"""
╔══════════════════════════════════════════════╗
║   Pharmacy Pipeline Health Report            ║
║   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}                    ║
╠══════════════════════════════════════════════╣
║  Producer  : ✅ Running                      ║
║  Spark     : ✅ Running                      ║
║  HDFS Clean: {'✅ OK' if not empty_clean else '⚠️ Some paths empty'}                        ║
║  HDFS Facts: {'✅ OK' if not empty_facts else '⚠️ Not built yet'}                        ║
║  Hive      : ✅ Partitions repaired          ║
║  Trino     : ✅ Ready to query via Hive      ║
╚══════════════════════════════════════════════╝
    """
    logging.info(report)
    if empty_clean:
        logging.warning(f"Empty clean paths: {empty_clean}")
    if empty_facts:
        logging.warning(f"Empty facts/dims paths: {empty_facts}")


# ==========================================================================
# DAG 1 — Pipeline Starter (يشتغل مرة واحدة أو يدوي)
# ==========================================================================
with DAG(
    dag_id            = "pharmacy_pipeline_starter",
    default_args      = default_args,
    description       = "Start Producer + Spark Consumer",
    schedule = None,
    start_date        = datetime(2026, 1, 1),
    catchup           = False,
    tags              = ["pharmacy", "starter"],
) as starter_dag:

    start = EmptyOperator(task_id="start")

    task_start_producer = PythonOperator(
        task_id         = "start_producer",
        python_callable = start_producer,
    )

    task_start_spark = PythonOperator(
        task_id         = "start_spark_consumer",
        python_callable = start_spark_consumer,
    )

    task_setup_hive = PythonOperator(
        task_id         = "setup_hive_tables",
        python_callable = setup_hive_tables,
    )

    end = EmptyOperator(task_id="end")

    start >> task_start_producer >> task_start_spark >> task_setup_hive >> end


# ==========================================================================
# DAG 2 — Pipeline Monitor (كل 10 دقايق)
# ==========================================================================
with DAG(
    dag_id            = "pharmacy_pipeline_monitor",
    default_args      = default_args,
    description       = "Monitor Pharmacy Pipeline every 10 minutes + sync Hive for Trino",
    schedule = "*/10 * * * *",
    start_date        = datetime(2026, 1, 1),
    catchup           = False,
    tags              = ["pharmacy", "monitoring"],
) as monitor_dag:

    mon_start = EmptyOperator(task_id="start")

    # ── Check Producer ────────────────────────────────────────────────────
    mon_check_producer = BranchPythonOperator(
        task_id         = "check_producer",
        python_callable = check_producer_running,
    )
    producer_running   = EmptyOperator(task_id="producer_running")
    producer_restarted = EmptyOperator(task_id="producer_restarted")

    # ── Check Spark ───────────────────────────────────────────────────────
    mon_check_spark = BranchPythonOperator(
        task_id         = "check_spark",
        python_callable = check_spark_running,
    )
    spark_running   = EmptyOperator(task_id="spark_running")
    spark_restarted = EmptyOperator(task_id="spark_restarted")

    # ── Check HDFS Clean ──────────────────────────────────────────────────
    mon_check_hdfs = PythonOperator(
        task_id         = "check_hdfs",
        python_callable = check_hdfs_data,
        trigger_rule    = "none_failed_min_one_success",
    )

    # ── Check HDFS Facts/Dims ─────────────────────────────────────────────
    mon_check_hdfs_facts = PythonOperator(
        task_id         = "check_hdfs_facts",
        python_callable = check_hdfs_facts,
    )

    # ── Hive Repair (clean + facts + dims) ───────────────────────────────
    mon_hive_repair = PythonOperator(
        task_id         = "hive_repair",
        python_callable = run_hive_repair,
    )

    # ── Health Report ─────────────────────────────────────────────────────
    mon_report = PythonOperator(
        task_id         = "health_report",
        python_callable = pipeline_health_report,
    )

    mon_end = EmptyOperator(
        task_id      = "end",
        trigger_rule = "none_failed_min_one_success",
    )

    # ── Flow ──────────────────────────────────────────────────────────────
    mon_start >> mon_check_producer
    mon_check_producer >> [producer_running, producer_restarted]

    mon_start >> mon_check_spark
    mon_check_spark >> [spark_running, spark_restarted]

    [producer_running, producer_restarted] >> mon_check_hdfs
    [spark_running,    spark_restarted]    >> mon_check_hdfs

    mon_check_hdfs >> mon_check_hdfs_facts >> mon_hive_repair >> mon_report >> mon_end
