"""Airflow 3 실습 | XCom으로 데이터 식별자와 MLflow Run ID만 전달한다."""
import re
import subprocess
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

# 하위 폴더와 --existing 모드 모두에서 dags/를 기준으로 프로젝트를 찾는다.
ROOT = next(p for p in Path(__file__).resolve().parents if p.name == "dags").parent
if (ROOT / "airflow-practice" / "pipeline.py").is_file():
    ROOT = ROOT / "airflow-practice"  # 기존 Airflow 저장소에 DAG만 복사한 경우


def run_ml(*args):
    # Airflow와 별도로 설치한 ML 환경에서 모델 코드를 실행한다.
    cmd = [str(ROOT / ".venv-ml/bin/python"), str(ROOT / "pipeline.py"), *args]
    output = subprocess.check_output(cmd, cwd=ROOT, text=True)
    print(output)
    return output.strip().splitlines()[-1]


@dag(
    dag_id="07_csv_auto",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Seoul"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    params={"max_depth": Param(5, type="integer", minimum=1, maximum=30)},
    tags=["04_mlops", "practice", "mlflow"],
)
def csv_classification():
    @task
    def validate_csv():
        # 실행마다 업로드 당시 확정한 데이터만 읽는다.
        data_id = get_current_context()["dag_run"].conf.get("data_id", "")
        if not isinstance(data_id, str) or not re.fullmatch(r"[0-9a-f]{64}", data_id):
            raise ValueError("Streamlit의 학습 탭에서 CSV를 올려 실행하세요.")
        return run_ml("validate", data_id)

    @task
    def train_and_log(data_id):
        context = get_current_context()
        depth = context["params"]["max_depth"]
        return run_ml("train", data_id, str(depth), context["run_id"])

    @task
    def publish_result(mlflow_run_id):
        return run_ml("publish", mlflow_run_id)

    data_id = validate_csv()
    mlflow_run_id = train_and_log(data_id)
    publish_result(mlflow_run_id)


csv_classification()
