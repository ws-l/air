#!/usr/bin/env bash
# 새 실습은 bash start.sh, 기존 Airflow 연동은 bash start.sh --existing
set -euo pipefail
cd "$(dirname "$0")"
ROOT="$PWD"
mode="${1:-standalone}"
case "$mode" in
  standalone) ports="8501 5000 8080" ;;
  --existing) ports="8501 5000"
    [[ -d ../dags && "${PWD##*/}" == airflow-practice ]] || {
      echo '기존 저장소의 dags/ 옆에 airflow-practice/을 풀어 주세요.'; exit 1; } ;;
  *) echo '사용법  bash start.sh [--existing]'; exit 1 ;;
esac
python3 - $ports <<'PY'
import socket,sys
for port in map(int,sys.argv[1:]):
    with socket.socket() as s:
        if s.connect_ex(("127.0.0.1",port)) == 0:
            sys.exit(f"{port} 포트가 이미 사용 중입니다. 기존 실습 서버를 확인하세요.")
PY
mkdir -p runtime/logs
if command -v uv >/dev/null; then
  UV="$(command -v uv)"
else
  if [[ ! -x .tools/bin/uv ]]; then
    python3 -m venv .tools
    .tools/bin/python -m pip install -q uv
  fi
  UV="$ROOT/.tools/bin/uv"
fi
install_env() {
  local v=".venv-$1"
  [[ -x "$v/bin/python" ]] || "$UV" venv --python 3.12 "$v"
  "$UV" pip install --python "$v/bin/python" -r "requirements-$1.txt" --quiet
}
echo "Python 3.12 환경을 준비하고 있습니다. 첫 실행 시 패키지를 설치합니다."
install_env ml
if [[ "$mode" == standalone ]]; then
  install_env airflow
  export PATH="$ROOT/.venv-airflow/bin:$PATH"
  export AIRFLOW_HOME="$ROOT/.airflow" AIRFLOW__CORE__DAGS_FOLDER="$ROOT/dags"
  export AIRFLOW_PRACTICE_OUTPUT="${AIRFLOW_PRACTICE_OUTPUT:-$ROOT/output}"
  export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__PARALLELISM=2
  export AIRFLOW__API__WORKERS=1 AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
  export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=10 AIRFLOW__CORE__EXECUTOR=LocalExecutor
  export AIRFLOW__API__PORT=8080 AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=False
else
  export AIRFLOW_HOME="${AIRFLOW_HOME:-$(cd .. && pwd)/.airflow}"
  if [[ -f ../.airflow/simple_auth_manager_passwords.json.generated ]]; then
    export AIRFLOW_HOME="$(cd .. && pwd)/.airflow"
  fi
  dest="../dags/07_csv_auto.py"
  if [[ -e "$dest" ]] && ! cmp -s "dags/04_mlops/07_csv_auto.py" "$dest"; then
    echo "같은 이름의 DAG가 있어 복사를 중단했습니다. $dest 내용을 확인하세요."; exit 1
  fi
  [[ -e "$dest" ]] || cp dags/04_mlops/07_csv_auto.py "$dest"
  echo "기존 Airflow의 dags/ 폴더에 07_csv_auto를 등록합니다."
fi
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR=false MLFLOW_DISABLE_TELEMETRY=true
export MLFLOW_TRACKING_URI=http://127.0.0.1:5000
export NO_PROXY="localhost,127.0.0.1,${NO_PROXY:-}" no_proxy="localhost,127.0.0.1,${no_proxy:-}"
export STREAMLIT_BROWSER_GATHER_USAGE_STATS=false
if [[ -n "${CODESPACE_NAME:-}" ]]; then
  domain="${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
  mlhost="$CODESPACE_NAME-5000.$domain"
  export MLFLOW_SERVER_ALLOWED_HOSTS="localhost,localhost:5000,127.0.0.1,127.0.0.1:5000,$mlhost,$mlhost:443"
  export MLFLOW_SERVER_CORS_ALLOWED_ORIGINS="http://localhost:5000,http://127.0.0.1:5000,https://$mlhost"
  export STREAMLIT_BROWSER_SERVER_ADDRESS="$CODESPACE_NAME-8501.$domain"
  export STREAMLIT_BROWSER_SERVER_PORT=443
fi
pids=()
launch_service() {
  local label="$1"; shift
  setsid "$@" >"runtime/logs/$label.log" 2>&1 &
  pids+=("$!")
}
stop_services() {
  for pid in "${pids[@]}"; do kill -TERM -- "-$pid" 2>/dev/null || true; done
}
trap stop_services EXIT
trap 'exit 0' INT TERM HUP
if [[ "$mode" == standalone ]]; then
  launch_service airflow "$ROOT/.venv-airflow/bin/airflow" standalone
fi
launch_service mlflow "$ROOT/.venv-ml/bin/mlflow" server --host 127.0.0.1 --port 5000 --workers 1 \
  --backend-store-uri "sqlite:///$ROOT/runtime/mlflow.db" --artifacts-destination "file://$ROOT/runtime/artifacts"
launch_service streamlit "$ROOT/.venv-ml/bin/streamlit" run app.py --server.headless=true \
  --server.address=127.0.0.1 --server.port=8501 --server.maxUploadSize=10 --server.fileWatcherType=none
echo "서버 시작 중…  로그는 runtime/logs/에 저장합니다."
for i in $(seq 1 180); do
  for pid in "${pids[@]}"; do
    kill -0 "$pid" 2>/dev/null || { echo "서버 실행 실패"; tail -n 12 runtime/logs/*.log; exit 1; }
  done
  if curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:5000/health >/dev/null 2>&1 &&
     curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:8501/_stcore/health >/dev/null 2>&1 &&
     { [[ "$mode" == --existing ]] || curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:8080/api/v2/monitor/health >/dev/null 2>&1; }; then
    break
  fi
  if [[ "$i" == 180 ]]; then echo "시작 지연. runtime/logs/를 확인하세요."; exit 1; fi
  sleep 1
done
# DAG 등록을 기다린다. 이때는 실행 요청을 보내지 않는다.
echo "Airflow에서 07_csv_auto 등록을 확인합니다."
"$ROOT/.venv-ml/bin/python" airflow_api.py
if [[ -n "${CODESPACE_NAME:-}" ]]; then
  echo "Streamlit  https://$CODESPACE_NAME-8501.$domain"
  echo "Airflow    https://$CODESPACE_NAME-8080.$domain"
  echo "MLflow     https://$CODESPACE_NAME-5000.$domain"
fi
echo 'PORTS 탭에서 8501 (Streamlit)을 열어 CSV를 업로드하세요. Airflow는 8080, MLflow는 5000입니다.'
if [[ "$mode" == standalone ]]; then
  echo 'Airflow 로그인 계정은 admin입니다. 새 터미널에서 다음 명령으로 비밀번호를 확인하세요.'
  printf 'cat "%s/simple_auth_manager_passwords.json.generated"\n' "$AIRFLOW_HOME"
fi
echo '실습 중 이 터미널을 열어 두세요. 종료는 Ctrl+C입니다.'
wait -n || true
echo '서비스가 종료되었습니다. runtime/logs/를 확인하세요.'
exit 1
