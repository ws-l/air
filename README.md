# Apache Airflow 실습 (GitHub Codespaces)

브라우저만 있으면 **설치 없이** Apache Airflow를 직접 띄워 보고 DAG를 만들어 보는 실습 자료입니다.
Codespace를 열면 Airflow 설치 → DB 초기화 → 웹 UI 실행까지 자동으로 진행됩니다.

| 항목 | 내용 |
|---|---|
| Airflow | **3.4.0** (공식 constraints 파일로 의존성 고정) |
| Python | 3.12 (`mcr.microsoft.com/devcontainers/python:1-3.12-bookworm`) |
| 실행 방식 | `airflow standalone` (API 서버 + 스케줄러 + DAG 프로세서 + 트리거러, LocalExecutor, SQLite) |
| 권장 머신 | 4-core / 8GB (2-core도 동작하지만 느림) |
| 대상 | 파이썬·pandas에 익숙한 데이터 사이언스 학습자 |

```
.
├── .devcontainer/
│   ├── devcontainer.json    # Codespace 설정 (이미지, 환경변수, 포트 8080)
│   ├── setup.sh             # 최초 1회: Airflow 설치 + airflow db migrate
│   └── start-airflow.sh     # 시작할 때마다: airflow standalone 백그라운드 실행
├── dags/
│   ├── 01_hello_bash.py              # BashOperator 헬로월드
│   ├── 02_taskflow_xcom.py           # TaskFlow API(@dag/@task) + XCom
│   ├── 03_branching.py               # fan-out/fan-in, @task.branch, trigger_rule
│   ├── 04_simple_etl.py              # 생성 데이터 → pandas → CSV/SQLite
│   └── 05_schedule_catchup_retry.py  # schedule, catchup, retries
├── output/        # (자동 생성) 04 ETL 결과물
└── .airflow/      # (자동 생성) AIRFLOW_HOME: airflow.cfg, airflow.db, 로그, 비밀번호 파일
```

---

## 1. Codespace 만들기

1. 이 저장소를 본인 GitHub 계정에 올리거나(Fork/새 저장소) 저장소 페이지로 이동합니다.
2. **Code ▾ → Codespaces 탭 → `...` → New with options...** 를 누릅니다.
3. Machine type을 **4-core** 로 선택하고 **Create codespace**.
   - 그냥 `Create codespace on main` 을 눌러도 `hostRequirements` 때문에 4-core 이상이 기본 선택됩니다.
4. 처음 생성 시 3~5분 정도 걸립니다. (Airflow 설치 중 — 터미널에 `postCreateCommand` 로그가 보입니다)
5. 설치가 끝나면 `start-airflow.sh` 가 Airflow를 띄우고, **포트 8080(Airflow UI)** 이 자동으로 브라우저에 열립니다.
   - 안 열리면: 하단 패널 **PORTS** 탭 → `Airflow UI (8080)` 의 🌐 아이콘 클릭.

> 💸 **요금 주의**: 개인 계정의 Codespaces 무료 사용량은 매월 "코어-시간" 단위입니다.
> 4-core 머신은 1시간에 4코어-시간을 씁니다. 실습이 끝나면 **Codespace를 Stop** 하세요
> (github.com/codespaces → `...` → Stop codespace). 30분 동안 아무것도 안 하면 자동으로 멈춥니다.

## 2. 로그인

Airflow 3의 standalone 모드는 **Simple Auth Manager** 를 사용하고, 처음 실행할 때 `admin` 계정의 비밀번호를 무작위로 만듭니다.

- 아이디: `admin`
- 비밀번호: 아래 파일에 있습니다.

```bash
cat $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated
# {"admin": "xxxxxxxxxxxxxxxx"}
```

(`AIRFLOW_HOME` = 저장소의 `.airflow/` 폴더. `start-airflow.sh` 가 끝날 때 터미널에도 출력해 줍니다.)

> 포트 8080은 기본적으로 **Private** 입니다. 본인 GitHub 계정으로만 접근되니 그대로 두세요.

## 3. UI 한 바퀴 둘러보기 (10분)

| 화면 | 볼 것 |
|---|---|
| **Dags** (목록) | `01_` ~ `05_` 5개 DAG. 왼쪽 토글 = 일시정지/활성. 태그(`practice`)로 필터 |
| DAG → **Grid** | 가로축 = DAG run(실행 회차), 세로축 = 태스크. 네모 색 = 상태 |
| DAG → **Graph** | 태스크 의존성 그림. 실행 중 색이 실시간으로 바뀜 |
| 태스크 인스턴스 → **Logs** | `print()` / echo 출력이 여기 남습니다. 시도(try)별로 따로 저장 |
| 태스크 인스턴스 → **XCom** | 태스크가 return 한 값 |
| DAG → **Code** | 서버가 읽은 DAG 소스 |
| 상단 **Browse / Admin** | DAG Runs, Connections, Variables, Pools 등 |

상태 색: 🟩 success · 🟥 failed · 🟧 up_for_retry · 🩷 skipped · 🟨 queued/running

새 DAG는 **기본적으로 일시정지(paused)** 상태로 등록됩니다. 토글을 켜거나 ▶ (Trigger)로 실행하세요.

---

## 4. 실습

각 DAG 파일 맨 위 docstring에 "배울 것 / 해보기"가 정리되어 있습니다. 파일을 열어 놓고 따라 하세요.
**DAG 파일을 저장하면 몇 초 뒤 UI에 자동으로 반영됩니다.** (안 바뀌면 새로고침)

### 01. BashOperator 헬로월드 — `01_hello_bash`
- DAG = 태스크들의 묶음 + 의존성(`>>`). `with DAG(...)` 블록 안에서 Operator를 만들면 DAG에 등록됩니다.
- `{{ ds }}`, `{{ run_id }}` 같은 **Jinja 템플릿**은 실행 시점에 값이 채워집니다.

**해보기**: ▶ Trigger → Graph 에서 초록색이 되면 `show_context` 의 Logs 확인.
**과제**: `date` 와 `ls -al` 을 출력하는 태스크를 추가하고 `say_hello >> [새 태스크, show_context]` 처럼 병렬로 연결해 보기.

### 02. TaskFlow API와 XCom — `02_taskflow_xcom`
- `@task` 를 붙인 파이썬 함수 = 태스크. **return 값은 XCom에 자동 저장**되고, 다른 태스크 인자로 넘기면 의존성도 자동으로 생깁니다.
- `params` 로 실행할 때마다 값을 바꿀 수 있습니다.

**해보기**: ▶ Trigger 를 누르면 나오는 폼에서 `n` 을 100으로 바꿔 실행 → `compute_stats` 의 XCom 탭 확인.
**과제**: 표준편차를 계산하는 태스크(`statistics.stdev`)를 추가해 `report` 에 넘기기.
**주의**: XCom은 메타데이터 DB에 저장됩니다. DataFrame 같은 큰 데이터는 파일로 저장하고 **경로만** 넘기세요 (→ 04).

### 03. 의존성과 분기 — `03_branching`
- `start >> [a, b]` (fan-out), `[a, b] >> decide` (fan-in)
- `@task.branch` 는 **다음에 실행할 task_id를 return** 합니다. 선택 안 된 쪽은 `skipped`.
- 분기 뒤에 합치는 `join` 은 기본 규칙(`all_success`)이면 skipped 때문에 같이 skip 됩니다 → `trigger_rule="none_failed_min_one_success"`.

**해보기**: 여러 번 실행하며 Graph에서 분홍색(skipped) 경로 확인. Trigger 폼에서 `force_path` 를 바꿔 보기.
**과제**: `join` 의 `trigger_rule` 을 지우고 실행 → `join`, `end` 가 어떻게 되는지 확인하고 원인 설명하기.

### 04. 간단한 ETL — `04_simple_etl`
- Extract(가상 주문 데이터 500건 생성) → Transform(pandas 정제·집계) → Load(SQLite `output/warehouse.db`)
- 단계마다 파일로 저장하고 XCom으로는 경로만 전달
- 같은 날짜를 다시 돌려도 결과가 같도록 **delete-insert** 로 적재 (멱등성)

**해보기**: 실행 후 터미널에서
```bash
ls -R output/
python -c "import sqlite3, pandas as pd; print(pd.read_sql('select * from daily_sales', sqlite3.connect('output/warehouse.db')))"
```
같은 run을 **Clear** 해서 다시 돌려도 행이 중복되지 않는지 확인하세요.
**과제**: `transform` 에 결제수단(`payment`)별 매출 집계를 추가하고 `payment_sales` 테이블로 적재하기.

### 05. 스케줄 · catchup · retry — `05_schedule_catchup_retry`
- `schedule="@daily"` 의 run은 **처리 대상 기간이 끝난 뒤** 실행됩니다. (`data_interval_start` ~ `data_interval_end`)
- `catchup=True` + `start_date` = 3일 전 → **토글을 켜는 순간 밀린 기간의 run이 여러 개** 생깁니다. (Airflow 3 기본값은 `catchup=False`)
- `flaky_api` 는 1·2번째 시도에서 일부러 실패 → `retries=3`, `retry_delay=10초` 로 자동 재시도 후 성공

**해보기**: 토글 ON → Grid에서 run 여러 개 생성 확인 → `flaky_api` 가 🟧(up_for_retry) 였다가 🟩 되는 과정 관찰 → Logs에서 시도별 로그 비교.
**과제**
1. `retries` 를 1로 줄이면? (실패해야 정상)
2. `catchup=False` 로 바꾸고 DAG를 삭제(🗑) 후 다시 켜면 run이 몇 개 생기는지 비교
3. `schedule` 을 cron `"0 */6 * * *"` (6시간마다)로 바꿔 보기
4. CLI 백필 (아래 CLI 섹션)

---

## 5. 자주 쓰는 CLI

Codespace의 터미널(`` Ctrl+` ``)에서 실행합니다.

```bash
airflow version
airflow dags list                       # 등록된 DAG 목록
airflow dags list-import-errors         # DAG 파일 파싱 오류 확인 ← 새 DAG가 안 보이면 제일 먼저!
airflow tasks list 03_branching         # DAG의 태스크 목록

# 스케줄러 없이 DAG 한 번 실행해 보기 (디버깅용, 로그가 터미널에 바로 출력)
airflow dags test 01_hello_bash
airflow dags test 04_simple_etl 2026-12-01      # 특정 날짜(logical date)로 실행

# 태스크 하나만 테스트 (의존성/상태 무시)
airflow tasks test 02_taskflow_xcom generate_numbers

# 스케줄러를 통해 실행 / 일시정지 해제
airflow dags unpause 05_schedule_catchup_retry
airflow dags trigger 02_taskflow_xcom --conf '{"n": 50}'

# 백필: 지정한 기간의 run을 만들어 실행 (완료된 run도 다시 실행)
airflow backfill create --dag-id 05_schedule_catchup_retry \
  --from-date $(date -d '3 days ago' +%F) --to-date $(date -d 'yesterday' +%F) \
  --reprocess-behavior completed

# 설정 확인
airflow config get-value core dags_folder
airflow info
```

Airflow 프로세스 관리:

```bash
tail -f $AIRFLOW_HOME/standalone.log      # 서버 로그 보기
pkill -f "airflow"                        # 중지
bash .devcontainer/start-airflow.sh       # 다시 시작
```

---

## 6. 트러블슈팅

| 증상 | 확인/해결 |
|---|---|
| 8080 페이지가 안 열림 / 502 | 아직 기동 중일 수 있습니다(1~2분). `tail -f $AIRFLOW_HOME/standalone.log` 확인. 안 떠 있으면 `bash .devcontainer/start-airflow.sh` |
| Codespace를 Stop 후 다시 열었더니 UI가 없음 | 재시작 시 자동 실행되지만, 실패했다면 위와 같이 수동 실행 |
| 비밀번호 파일이 없음 | Airflow가 한 번이라도 떠야 생성됩니다. 로그 확인 후 `cat $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated` |
| 로그인했는데 계속 로그인 화면 | 브라우저 쿠키 문제일 수 있음 → 시크릿 창으로 접속. 그래도 안 되면 `pkill -f airflow && bash .devcontainer/start-airflow.sh` |
| 새로 만든 DAG가 목록에 없음 | ① `airflow dags list-import-errors` ② 파일이 `dags/` 안에 있는지 ③ `dag_id` 중복 아닌지 ④ UI 상단의 import error 배너 |
| 태스크가 계속 queued | 스케줄러가 죽었을 수 있음 → 로그 확인 후 재시작 |
| 태스크가 "Execution API"/connection 오류로 실패 | `start-airflow.sh` 가 Codespaces에서 `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:8080/execution/` 을 설정합니다. 스크립트를 거치지 않고 직접 `airflow standalone` 을 실행했다면 이 변수를 export 하세요 |
| UI 링크가 `localhost:8080` 으로 이동 | 스크립트 밖에서 실행해 `AIRFLOW__API__BASE_URL` 이 빠진 경우 → 스크립트로 재시작 |
| 처음부터 깨끗하게 다시 | `pkill -f airflow; rm -rf .airflow output; airflow db migrate; bash .devcontainer/start-airflow.sh` |
| 설치가 실패함(`postCreateCommand` 오류) | 터미널에서 `bash .devcontainer/setup.sh` 재실행. 또는 Command Palette → *Codespaces: Rebuild Container* |
| 느림 | 2-core 머신이면 4-core로 변경 (github.com/codespaces → `...` → Change machine type) |

### Codespaces 프록시 관련 설정 (참고)
브라우저는 `https://<codespace이름>-8080.app.github.dev` 로 접속하지만, Airflow 내부의 태스크 실행기는 **Execution API** 를 `localhost` 로 호출해야 합니다(공개 URL은 GitHub 인증이 필요하기 때문).
그래서 `start-airflow.sh` 에서 두 값을 함께 지정합니다.

```bash
AIRFLOW__API__BASE_URL=https://${CODESPACE_NAME}-8080.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN}
AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:8080/execution/
```
(`execution_api_server_url` 을 비워두면 `base_url` + `/execution/` 이 되므로, base_url만 바꾸면 태스크가 실패합니다.)

---

## 7. 더 해볼 것
- `airflow.sdk` 의 `Asset` 으로 데이터 기반 스케줄링(04가 끝나면 다른 DAG 실행)
- `@task.virtualenv` 로 태스크별 다른 패키지 버전 사용
- Connections/Variables 를 UI에서 만들고 `Variable.get()` 으로 읽기
- Sensor (`FileSensor`) 로 `output/` 에 파일이 생길 때까지 기다리기

## 8. Codespaces 없이 로컬에서 (Linux/macOS/WSL2)
Airflow는 Windows에서 직접 실행되지 않습니다. WSL2 또는 VS Code Dev Containers(Docker)로 이 저장소를 열면 같은 설정이 그대로 적용됩니다.
수동으로 하려면:
```bash
python3.12 -m venv .venv && source .venv/bin/activate
export AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
bash .devcontainer/setup.sh
airflow standalone
```
