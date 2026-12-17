"""소규모 CSV 실습. 읽기 → 결측치 대체 → 저장을 하나의 DAG로 실행합니다."""

import os
from datetime import datetime, timezone
from pathlib import Path

# Airflow 3.x / 2.4+
try:
    from airflow.sdk import DAG
except ImportError:
    from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

# 이 파일의 위치는 <프로젝트>/dags/02_etl/06_csv_imputation.py 입니다.
ROOT = Path(__file__).resolve().parents[2]
INPUT = ROOT / "samples" / "products_missing.csv"
OUTPUT_DIR = Path(os.environ.get("AIRFLOW_PRACTICE_OUTPUT", ROOT / "output"))
OUTPUT = OUTPUT_DIR / "products_imputed.csv"


# Task 1. 원본을 읽고, 작은 실습 데이터를 행별 딕셔너리 목록으로 반환합니다.
def read_csv():
    import pandas as pd

    df = pd.read_csv(INPUT, encoding="utf-8-sig", dtype=str, keep_default_na=False)
    if df.empty or not {"price", "quantity"}.issubset(df.columns):
        raise ValueError("price, quantity 열과 한 행 이상의 데이터가 필요합니다.")

    print(f"읽기 완료 | {INPUT} | {len(df)}행")
    return df.to_dict(orient="records")  # Airflow가 반환값을 XCom에 저장


# Task 2. ti는 Airflow가 실행할 때 제공하는 Task Instance입니다.
def impute_missing(ti):
    import pandas as pd

    rows = ti.xcom_pull(task_ids="read_csv")
    df = pd.DataFrame(rows)

    # 빈칸과 숫자로 변환할 수 없는 값은 NaN으로 처리합니다.
    price = pd.to_numeric(df["price"], errors="coerce")
    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    quantity = quantity.mask(quantity < 0)  # 이 예제에서는 음수 수량도 결측치

    if price.isna().all() or quantity.isna().all():
        raise ValueError("가격 또는 수량에 유효한 값이 없어 대체값을 계산할 수 없습니다.")

    # 가격은 평균, 수량은 중앙값으로 대체합니다.
    df["price"] = price.fillna(price.mean())
    df["quantity"] = quantity.fillna(quantity.median())

    print(f"price | {price.isna().sum()}건 대체 | 평균 {price.mean():g}")
    print(f"quantity | {quantity.isna().sum()}건 대체 | 중앙값 {quantity.median():g}")
    return df.to_dict(orient="records")


# Task 3. 대체 결과를 받아 원본과 다른 파일에 저장합니다.
def save_csv(ti):
    import pandas as pd

    rows = ti.xcom_pull(task_ids="impute_missing")
    df = pd.DataFrame(rows)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUTPUT, index=False, encoding="utf-8-sig", float_format="%.15g")
    print(f"저장 완료 | {OUTPUT} | {len(df)}행")


with DAG(
    dag_id="demo_csv_imputation",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["02_etl", "practice", "imputation"],
    is_paused_upon_creation=False,
) as dag:
    read = PythonOperator(task_id="read_csv", python_callable=read_csv)
    impute = PythonOperator(task_id="impute_missing", python_callable=impute_missing)
    save = PythonOperator(task_id="save_csv", python_callable=save_csv)

    read >> impute >> save
