#!/usr/bin/env bash
# Codespace 시작 시마다 실행: `airflow standalone`을 백그라운드로 띄웁니다.
# 수동 재시작: bash .devcontainer/start-airflow.sh
set -uo pipefail

AIRFLOW_HOME="${AIRFLOW_HOME:-$(pwd)/.airflow}"
LOG_FILE="${AIRFLOW_HOME}/standalone.log"
PASSWORD_FILE="${AIRFLOW_HOME}/simple_auth_manager_passwords.json.generated"
mkdir -p "${AIRFLOW_HOME}"

if pgrep -f "airflow standalone" > /dev/null; then
  echo ">>> Airflow가 이미 실행 중입니다. (로그: ${LOG_FILE})"
  exit 0
fi

# --- Codespaces 프록시 URL 대응 ---------------------------------------------
# 브라우저는 https://<codespace>-8080.app.github.dev 로 접속하므로 UI가 만드는 링크/리다이렉트가
# 그 주소를 쓰도록 base_url을 지정합니다.
# 단, 태스크 실행기는 Execution API를 내부 주소(localhost)로 호출해야 합니다.
# (공개 URL은 GitHub 로그인이 필요해서 태스크가 접근할 수 없음)
if [[ -n "${CODESPACE_NAME:-}" ]]; then
  export AIRFLOW__API__BASE_URL="https://${CODESPACE_NAME}-8080.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
  export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:8080/execution/"
  echo ">>> Codespaces 감지: UI 주소 = ${AIRFLOW__API__BASE_URL}"
fi

echo ">>> airflow standalone 시작 (로그: ${LOG_FILE})"
# setsid + nohup: postStartCommand 셸이 끝나도 프로세스가 살아있도록 분리 실행
setsid nohup airflow standalone > "${LOG_FILE}" 2>&1 < /dev/null &

# API 서버가 뜰 때까지 최대 3분 대기
for _ in $(seq 1 90); do
  if curl -fs http://localhost:8080/api/v2/monitor/health > /dev/null 2>&1; then
    echo ">>> Airflow UI 준비 완료: 포트 8080 (VS Code 'PORTS' 탭 → 'Airflow UI')"
    if [[ -f "${PASSWORD_FILE}" ]]; then
      echo ">>> 로그인 정보 (${PASSWORD_FILE}):"
      cat "${PASSWORD_FILE}"; echo
    fi
    exit 0
  fi
  sleep 2
done

echo ">>> 아직 준비되지 않았습니다. 로그를 확인하세요: tail -f ${LOG_FILE}"
exit 0
