import csv
import json
from datetime import datetime, timezone
from pathlib import Path

# Airflow 3.x / 2.4+ compatibility
try:
    from airflow.sdk import DAG
except ImportError:
    from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError:
    from airflow.operators.python import PythonOperator
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator

DATA_DIR = Path.home() / "airflow_demo_data"
RAW = DATA_DIR / "raw.csv"
CLEAN = DATA_DIR / "clean.csv"
REPORT = DATA_DIR / "report.json"


def create_data():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RAW.write_text(
        "product,price,quantity\n"
        "A,1000,3\nB,2000,2\nC,,2\nD,1500,-1\nE,3000,1\n",
        encoding="utf-8",
    )
    print(f"Created: {RAW}")


def preprocess_data():
    with RAW.open(encoding="utf-8") as src, CLEAN.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.writer(dst)
        writer.writerow(["product", "price", "quantity", "sales"])
        for row in csv.DictReader(src):
            try:
                price = int(row["price"])
                quantity = int(row["quantity"])
            except (ValueError, TypeError):
                continue
            if price <= 0 or quantity <= 0:
                continue
            writer.writerow([row["product"], price, quantity, price * quantity])
    print(f"Created: {CLEAN}")


def analyze_data():
    with CLEAN.open(encoding="utf-8") as f:
        sales = [int(row["sales"]) for row in csv.DictReader(f)]
    report = {
        "count": len(sales),
        "total_sales": sum(sales),
        "average_sales": round(sum(sales) / len(sales), 2) if sales else 0,
    }
    REPORT.write_text(json.dumps(report, indent=2), encoding="utf-8")


def print_report():
    print(REPORT.read_text(encoding="utf-8"))


DAG_OPTIONS = dict(
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["02_etl", "practice", "etl-demo"],
    is_paused_upon_creation=False,
)

# DAG 01: Extract
with DAG("demo_01_extract", **DAG_OPTIONS) as dag01:
    extract = PythonOperator(task_id="create_data", python_callable=create_data)
    trigger02 = TriggerDagRunOperator(
        task_id="trigger_dag_02",
        trigger_dag_id="demo_02_transform",
        wait_for_completion=False,
    )
    extract >> trigger02

# DAG 02: Transform
with DAG("demo_02_transform", **DAG_OPTIONS) as dag02:
    transform = PythonOperator(task_id="preprocess_data", python_callable=preprocess_data)
    trigger03 = TriggerDagRunOperator(
        task_id="trigger_dag_03",
        trigger_dag_id="demo_03_load",
        wait_for_completion=False,
    )
    transform >> trigger03

# DAG 03: Analyze and Load
with DAG("demo_03_load", **DAG_OPTIONS) as dag03:
    analyze = PythonOperator(task_id="analyze_data", python_callable=analyze_data)
    report = PythonOperator(task_id="print_report", python_callable=print_report)
    analyze >> report
