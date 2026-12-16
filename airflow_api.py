"""같은 Codespace의 Airflow 3 Simple Auth Manager 및 REST API v2 연동."""
import json
import os
import time
from functools import lru_cache
from pathlib import Path

import requests

BASE = "http://127.0.0.1:8080"
DAG = "/api/v2/dags/07_csv_auto"
PASSWORDS = Path(os.environ.get("AIRFLOW_HOME", ".airflow")) / "simple_auth_manager_passwords.json.generated"


@lru_cache(maxsize=1)
def token():
    # 인증 정보는 로컬 서버 프로세스에서만 사용한다.
    try:
        password = json.loads(PASSWORDS.read_text(encoding="utf-8"))["admin"]
    except (OSError, ValueError, KeyError) as exc:
        raise RuntimeError("Airflow의 admin 비밀번호 파일과 AIRFLOW_HOME을 확인하세요.") from exc
    response = requests.post(
        BASE + "/auth/token", json={"username": "admin", "password": password},
        timeout=5, allow_redirects=False,
    )
    if response.status_code not in (200, 201):
        raise RuntimeError("Airflow 인증에 실패했습니다. Simple Auth Manager 설정을 확인하세요.")
    return response.json()["access_token"]


def api(method, path, **kwargs):
    for attempt in range(2):
        response = requests.request(
            method, BASE + path, headers={"Authorization": "Bearer " + token()},
            timeout=8, allow_redirects=False, **kwargs,
        )
        if response.status_code != 401 or attempt == 1:
            break
        token.cache_clear()
    if method == "POST" and response.status_code == 409:
        # 응답이 유실되어 재시도한 경우에도 같은 실행 한 건만 조회한다.
        return state(kwargs["json"]["dag_run_id"])
    if response.status_code == 404:
        raise RuntimeError("Airflow에 DAG 또는 실행 기록이 아직 없습니다. 07_csv_auto 등록을 확인하세요.")
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"Airflow가 요청을 거절했습니다. HTTP {response.status_code}")
    return response.json()


def ready():
    if api("GET", DAG)["is_paused"]:
        raise RuntimeError("Airflow에서 07_csv_auto 토글을 켜 주세요.")


def trigger(job):
    ready()
    return api("POST", DAG + "/dagRuns", json={
        "dag_run_id": job["id"],
        "logical_date": None,
        "conf": {"data_id": job["data_id"], "max_depth": job["depth"]},
    })


def state(job_id):
    return api("GET", DAG + "/dagRuns/" + job_id)


if __name__ == "__main__":
    for i in range(60):
        try:
            ready()
            print("Airflow API 연결 및 DAG 등록을 확인했습니다.")
            break
        except (RuntimeError, requests.RequestException) as exc:
            if i == 59:
                print("DAG 준비가 늦어지고 있습니다.", str(exc))
                print("Airflow의 상태를 확인한 뒤 Streamlit에서 재시도할 수 있습니다.")
                break
            time.sleep(2)
