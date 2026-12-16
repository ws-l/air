"""
실습 03. 의존성과 분기 (@task.branch, trigger_rule)
====================================================
배울 것
- 리스트를 이용한 fan-out / fan-in 의존성: start >> [a, b] >> join
- @task.branch: 반환한 task_id 의 경로만 실행하고 나머지는 skipped 처리
- trigger_rule: 분기 뒤에 다시 합칠 때 기본값(all_success)이면 skip 때문에 멈춘다
  → "none_failed_min_one_success" 로 해결

해보기
1) 여러 번 실행해서 Graph 뷰에서 어떤 경로가 skipped(분홍색) 되는지 관찰
2) Trigger 설정에서 force_path 를 "train_model" / "skip_training" 으로 지정해 보기
3) 과제: join 태스크의 trigger_rule 을 지우고 실행하면 어떻게 되는지 확인
"""

import random

import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, dag, task


@dag(
    dag_id="03_branching",
    description="fan-out/fan-in 의존성과 분기",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    params={
        "force_path": Param(
            "auto",
            type="string",
            enum=["auto", "train_model", "skip_training"],
            description="auto 면 데이터 품질 점수로 결정",
        )
    },
    tags=["01_basic", "practice", "03-branching"],
)
def branching():
    start = EmptyOperator(task_id="start")

    # --- fan-out: 두 소스를 병렬로 검사 ---------------------------------
    @task
    def check_source_a() -> float:
        score = round(random.uniform(0.5, 1.0), 2)
        print(f"소스 A 품질 점수: {score}")
        return score

    @task
    def check_source_b() -> float:
        score = round(random.uniform(0.5, 1.0), 2)
        print(f"소스 B 품질 점수: {score}")
        return score

    # --- fan-in + 분기 ------------------------------------------------
    @task.branch
    def decide(score_a: float, score_b: float, params=None) -> str:
        """다음에 실행할 task_id 를 반환한다 (리스트로 여러 개도 가능)"""
        if params["force_path"] != "auto":
            return params["force_path"]
        avg = (score_a + score_b) / 2
        print(f"평균 품질 점수 = {avg:.2f}")
        return "train_model" if avg >= 0.75 else "skip_training"

    @task
    def train_model():
        print("품질이 좋으니 모델을 학습합니다 🧠")

    @task
    def skip_training():
        print("품질이 낮아 학습을 건너뜁니다. 데이터 팀에 알림 📨")

    # 분기 후 합류: 한쪽이 skipped 여도 실행되도록 trigger_rule 지정
    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
    end = EmptyOperator(task_id="end")

    score_a = check_source_a()
    score_b = check_source_b()
    start >> [score_a, score_b]

    branch = decide(score_a, score_b)
    branch >> [train_model(), skip_training()] >> join >> end


branching()
