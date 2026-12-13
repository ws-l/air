#!/usr/bin/env bash
# Codespace 생성 시 1회 실행: Airflow 설치 + 메타데이터 DB 초기화
set -euo pipefail

AIRFLOW_VERSION="3.4.0"
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

echo ">>> Airflow ${AIRFLOW_VERSION} 설치 (Python ${PYTHON_VERSION})"
echo ">>> constraints: ${CONSTRAINT_URL}"

python -m pip install --upgrade pip
# 공식 constraints 파일로 의존성 버전을 고정해야 설치가 재현 가능합니다.
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" pandas --constraint "${CONSTRAINT_URL}"

mkdir -p "${AIRFLOW_HOME}" "${AIRFLOW_PRACTICE_OUTPUT:-output}"

echo ">>> 메타데이터 DB 초기화 (airflow db migrate)"
airflow db migrate

echo ">>> 설치 완료: $(airflow version)"
