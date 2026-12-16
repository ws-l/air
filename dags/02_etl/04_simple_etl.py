"""
실습 04. 간단한 ETL: 데이터 생성 → pandas 변환 → CSV + SQLite 적재
=====================================================================
배울 것
- Extract / Transform / Load 를 태스크로 나누는 이유 (실패 지점만 재실행 가능)
- 큰 데이터는 XCom 이 아니라 "파일 경로"만 주고받기
- 실행 날짜(ds)별로 파일을 나눠 저장 → 같은 날짜를 다시 돌려도 결과가 같다(멱등성)

데이터
- 외부 네트워크 없이 항상 동작하도록, 가상의 "온라인 쇼핑몰 주문" 데이터를 생성합니다.
  (seed 를 날짜로 고정 → 같은 날짜는 항상 같은 데이터)

결과물 (기본: 저장소의 output/ 폴더)
- output/raw/orders_<ds>.csv          : 원본
- output/processed/daily_sales_<ds>.csv : 카테고리별 집계
- output/warehouse.db (SQLite)        : daily_sales 테이블

해보기
1) 실행 후 터미널에서:  sqlite3 output/warehouse.db "select * from daily_sales;"
   (sqlite3 가 없으면: python -c "import sqlite3,pandas as pd; print(pd.read_sql('select * from daily_sales', sqlite3.connect('output/warehouse.db')))")
2) 같은 날짜로 두 번 실행해도 행이 중복되지 않는지 확인 (멱등성)
3) 과제: transform 에 '결제수단별 매출' 집계를 추가하고 별도 테이블로 저장해 보기
"""

import os
import sqlite3
from pathlib import Path

import pendulum

from airflow.sdk import dag, get_current_context, task

# 결과물 폴더: 환경변수 AIRFLOW_PRACTICE_OUTPUT (start.sh에서 지정) → 없으면 저장소/output
OUTPUT_DIR = Path(os.environ.get("AIRFLOW_PRACTICE_OUTPUT", next(p for p in Path(__file__).resolve().parents if p.name == "dags").parent / "output"))


def _run_date() -> str:
    """실행 기준 날짜(YYYY-MM-DD). 수동 실행 등으로 logical_date 가 없으면 오늘 날짜."""
    ctx = get_current_context()
    return ctx.get("ds") or pendulum.now("UTC").to_date_string()


@dag(
    dag_id="04_simple_etl",
    description="생성 데이터 → pandas 변환 → CSV/SQLite 적재",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["02_etl", "practice", "04-etl"],
)
def simple_etl():
    @task
    def extract() -> str:
        import numpy as np
        import pandas as pd

        ds = _run_date()
        rng = np.random.default_rng(seed=int(ds.replace("-", "")))  # 날짜 → 재현 가능한 난수
        n = 500
        df = pd.DataFrame(
            {
                "order_id": [f"{ds}-{i:04d}" for i in range(n)],
                "category": rng.choice(["electronics", "fashion", "food", "books", "beauty"], size=n),
                "payment": rng.choice(["card", "bank", "points"], size=n, p=[0.7, 0.2, 0.1]),
                "quantity": rng.integers(1, 5, size=n),
                "unit_price": rng.integers(5, 300, size=n) * 1000,
            }
        )
        # 일부러 "지저분한" 데이터 섞기: 결측치, 음수 수량
        df.loc[rng.choice(n, 10, replace=False), "unit_price"] = None
        df.loc[rng.choice(n, 5, replace=False), "quantity"] = -1

        path = OUTPUT_DIR / "raw" / f"orders_{ds}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(path, index=False)
        print(f"[extract] {len(df)}행 저장 → {path}")
        return str(path)  # XCom 에는 경로(문자열)만!

    @task
    def transform(raw_path: str) -> str:
        import pandas as pd

        ds = _run_date()
        df = pd.read_csv(raw_path)
        before = len(df)

        # 1) 정제: 결측/이상치 제거
        df = df.dropna(subset=["unit_price"])
        df = df[df["quantity"] > 0]
        print(f"[transform] 정제: {before}행 → {len(df)}행")

        # 2) 파생 컬럼 + 3) 집계
        df["revenue"] = df["quantity"] * df["unit_price"]
        daily = (
            df.groupby("category", as_index=False)
            .agg(orders=("order_id", "count"), items=("quantity", "sum"), revenue=("revenue", "sum"))
            .sort_values("revenue", ascending=False)
        )
        daily.insert(0, "sales_date", ds)
        print(daily.to_string(index=False))

        path = OUTPUT_DIR / "processed" / f"daily_sales_{ds}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        daily.to_csv(path, index=False)
        return str(path)

    @task
    def load(processed_path: str) -> int:
        import pandas as pd

        df = pd.read_csv(processed_path)
        ds = df["sales_date"].iloc[0]
        db_path = OUTPUT_DIR / "warehouse.db"

        with sqlite3.connect(db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS daily_sales (
                    sales_date TEXT, category TEXT, orders INTEGER, items INTEGER, revenue REAL
                )
                """
            )
            # 멱등성: 같은 날짜 데이터를 지우고 다시 넣는다 (delete-insert 패턴)
            conn.execute("DELETE FROM daily_sales WHERE sales_date = ?", (ds,))
            df.to_sql("daily_sales", conn, if_exists="append", index=False)
            total = conn.execute("SELECT COUNT(*) FROM daily_sales").fetchone()[0]

        print(f"[load] {len(df)}행 적재 → {db_path} (테이블 전체 {total}행)")
        return len(df)

    load(transform(extract()))


simple_etl()
