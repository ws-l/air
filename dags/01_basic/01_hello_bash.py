"""
실습 01. BashOperator 헬로월드
================================
배울 것
- DAG 파일의 기본 구조: DAG 객체 + 태스크(Operator) + 의존성(>>)
- BashOperator로 셸 명령 실행
- Jinja 템플릿 변수 ({{ ds }}, {{ run_id }}) 사용

해보기
1) UI에서 `01_hello_bash` DAG을 켜고(토글) ▶ 버튼으로 수동 실행
2) 각 태스크의 Logs 탭에서 echo 결과 확인
3) CLI: airflow dags test 01_hello_bash
"""

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="01_hello_bash",
    description="BashOperator 헬로월드",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,  # None = 수동 실행 전용
    catchup=False,
    tags=["01_basic", "practice", "01-basics"],
) as dag:
    say_hello = BashOperator(
        task_id="say_hello",
        bash_command='echo "안녕하세요, Airflow! 👋"',
    )

    show_context = BashOperator(
        task_id="show_context",
        # {{ ... }} 는 실행 시점에 Jinja 템플릿으로 치환됩니다.
        env={"LAB_RUN_ID": "{{ run_id }}", "LAB_DS": "{{ ds | default('미지정') }}"},
        append_env=True,
        bash_command=(
            'echo "run_id = $LAB_RUN_ID"; '
            'echo "논리 날짜(ds) = $LAB_DS"; '
            'echo "작업 디렉터리 = $(pwd)"; '
            "python --version"
        ),
    )

    say_bye = BashOperator(
        task_id="say_bye",
        bash_command='echo "끝! 다음은 02_taskflow_xcom 으로 가세요."',
    )

    # 의존성: say_hello → show_context → say_bye
    say_hello >> show_context >> say_bye
