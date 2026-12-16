"""
실습 05. 스케줄 · catchup · retry
==================================
배울 것
- schedule: cron 문자열 / 프리셋(@daily, @hourly) / None
- data interval: 이 예제에서는 CronDataIntervalTimetable을 명시하여 매일 실행의 "처리 대상 기간"은 [전날 00:00, 오늘 00:00)
  → 실행은 기간이 끝난 뒤에 일어난다 (logical_date = 기간 시작)
- catchup=True: start_date 이후 누락된 기간을 스케줄러가 자동으로 실행. Airflow 3 기본값은 False
- retries / retry_delay: 일시적 실패 자동 재시도

이 DAG 의 동작
- start_date 를 "3일 전"으로 두고 catchup=True → DAG 을 켜는 순간 지난 3일치 run 이 생성됨
  (주의: 실무에서는 start_date 를 동적으로 바꾸면 안 됩니다. 실습 편의를 위한 설정!)
- flaky_api 태스크는 1, 2번째 시도에서 일부러 실패하고 3번째 시도에 성공 → Grid 뷰에서 재시도 관찰

해보기
1) DAG 을 켜고(토글) Grid 뷰에서 run 3개가 순서대로 생기는 것 확인
2) flaky_api 의 Logs 에서 시도(try) 번호별 로그 비교 (주황색 = up_for_retry)
3) 각 run 의 Details 에서 data_interval_start / end 확인
4) 과제: catchup=False 로 바꾸고 DAG 을 삭제 후 다시 켜면 run 이 몇 개 생기는지 비교
5) 과제: CLI 로 이미 끝난 기간을 다시 백필(재처리) →
         airflow backfill create --dag-id 05_schedule_catchup_retry \\
           --from-date $(date -d '3 days ago' +%F) --to-date $(date -d 'yesterday' +%F) \\
           --reprocess-behavior completed
"""

from datetime import timedelta

import pendulum

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

default_args = {
    "owner": "student",
    "retries": 3,  # 실패 시 최대 3번 재시도 (총 4번 시도)
    "retry_delay": timedelta(seconds=10),  # 실습용으로 짧게
}


@dag(
    dag_id="05_schedule_catchup_retry",
    description="스케줄, catchup, retry 실습",
    start_date=pendulum.today("UTC").subtract(days=3),  # 실습 전용: 항상 3일 전
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),  # 매일 00:00 UTC (cron 으로는 "0 0 * * *")
    catchup=True,
    is_paused_upon_creation=True,  # 수업에서 직접 켤 때 시작
    max_active_runs=2,  # 동시에 도는 run 수 제한
    default_args=default_args,
    tags=["03_schedule", "practice", "05-schedule"],
)
def schedule_catchup_retry():
    @task
    def show_interval(data_interval_start=None, data_interval_end=None, logical_date=None):
        print(f"logical_date        = {logical_date}")
        print(f"data_interval_start = {data_interval_start}")
        print(f"data_interval_end   = {data_interval_end}")
        print("→ 이 run 은 위 기간의 데이터를 처리한다고 생각하면 됩니다.")

    @task
    def flaky_api(ti=None):
        print(f"시도 번호(try_number) = {ti.try_number}")
        if ti.try_number < 3:
            raise ConnectionError("외부 API 가 일시적으로 응답하지 않습니다 (의도된 실패)")
        print("3번째 시도에서 성공! ✅")

    @task(retries=0)  # 태스크별로 default_args 를 덮어쓸 수 있다
    def finish():
        print("오늘 치 처리 완료")

    show_interval() >> flaky_api() >> finish()


schedule_catchup_retry()
