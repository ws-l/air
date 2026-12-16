"""
실습 02. TaskFlow API (@dag / @task) 와 XCom
=============================================
배울 것
- 파이썬 함수에 @task 를 붙이면 그대로 태스크가 된다
- 함수의 return 값은 XCom 으로 자동 저장되고, 다른 태스크의 인자로 넘기면 의존성이 자동 생성된다
- multiple_outputs=True 로 dict 의 각 키를 개별 XCom 으로 저장
- XCom 은 "작은 메타데이터"용! (큰 DataFrame 은 파일/DB 경로만 넘기기 → 실습 04)

해보기
1) 실행 후 UI → 태스크 클릭 → XCom 탭에서 저장된 값 확인
2) Trigger 시 params 의 n 값을 바꿔서 실행해 보기 (▶ 버튼 → 설정 입력)
"""

import random

import pendulum

from airflow.sdk import Param, dag, task


@dag(
    dag_id="02_taskflow_xcom",
    description="TaskFlow API 와 XCom 주고받기",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    params={"n": Param(10, type="integer", minimum=1, maximum=1000, description="생성할 숫자 개수")},
    tags=["01_basic", "practice", "02-taskflow"],
)
def taskflow_xcom():
    @task
    def generate_numbers(params=None) -> list[int]:
        """params 로 받은 n 개의 난수를 만든다 → return 값이 XCom 에 저장됨"""
        n = params["n"]
        numbers = [random.randint(1, 100) for _ in range(n)]
        print(f"생성된 숫자 {n}개: {numbers}")
        return numbers

    @task(multiple_outputs=True)
    def compute_stats(numbers: list[int]) -> dict:
        """dict 의 키(total, mean, max)가 각각 별도 XCom 으로 저장됨"""
        return {
            "total": sum(numbers),
            "mean": round(sum(numbers) / len(numbers), 2),
            "max": max(numbers),
        }

    @task
    def report(total: int, mean: float, max_value: int, ti=None) -> None:
        # ti(TaskInstance)로 XCom 을 직접 꺼낼 수도 있다 (TaskFlow 가 아닌 Operator 와 섞어 쓸 때 유용)
        raw = ti.xcom_pull(task_ids="generate_numbers")
        print(f"원본 개수={len(raw)}, 합계={total}, 평균={mean}, 최대={max_value}")

    numbers = generate_numbers()
    stats = compute_stats(numbers)
    # stats["total"] 처럼 키로 접근하면 해당 XCom 만 전달된다
    report(total=stats["total"], mean=stats["mean"], max_value=stats["max"])


taskflow_xcom()
