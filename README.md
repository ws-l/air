# Airflow 실습: CSV 업로드 후 분류 자동화

DAG: 00번 파일 하나가 DAG 세 개 정의, 01~05번, 07번 등

## 1. GitHub Codespaces에서 시작하기

### 전체 실습을 새 환경에서 실행

#### 1) 깃허브 개인계정 로그인 
#### 2) https://github.com/ws-l/air 접속 
#### 3) fork -> create fork 
#### 4) 본인 리포지터리에서 code -> codespaces -> create codespace on main
#### 5) 이후 터미널에서  bash start.sh 실행
#### 6) Ports 탭에서 Airlow 실행

또는 리포지터리 내용을 zip 으로 다운로드 후, 본인의 리포지터리를 생성하여 업로드, 코드스페이스 터미널에서 압축 해제

```bash
unzip airflow-practice.zip
bash airflow-practice/start.sh
```

스크립트가 있는 위치를 기준으로 `airflow-practice/dags/`를 읽음
- Python 3.12 가상환경 두 개를 만들고 Airflow 3.4.0, MLflow 3.8.1, Streamlit 1.52.2를 시작
- 첫 설치에는 패키지 다운로드
- 시작 터미널을 열어 두기

### B. 기존 Airflow가 있는 경우, dags의 파이썬 파일을 추가

이미 저장소 바로 아래의 `dags/`를 읽는 Airflow 3.4가 8080에서 실행 중이고, `.airflow/`에서 기본 Simple Auth Manager를 쓰는 경우에만 사용. 압축을 저장소 최상위에 풀고 다음 명령을 실행.

```bash
bash airflow-practice/start.sh --existing
```

이 옵션은 기존 저장소의 `dags/`에 py들을 복사하고 MLflow와 Streamlit을 시작. 기존 폴더에 같은 DAG ID가 있는 경우 A 권장. 

### 실습 순서와 확인 방법

이후 PORTS -> 8080을 열고 Airflow에서 `practice` 태그로 검색. 

| 폴더와 파일 | 시작 방법 | 확인할 결과 |
|---|---|---|
| `01_basic/01_hello_bash.py` | 01번 수동 실행 | Bash 작업 3개의 실행 순서와 로그. 논리 날짜가 없는 실행은 ‘미지정’ 표시 |
| `01_basic/02_taskflow_xcom.py` | 02번을 n=10으로 실행 | 태스크 간에 전달된 합계/평균·최댓값 |
| `01_basic/03_branching.py` | 03번에서 force_path 선택 | 분기 하나만 실행되고 join에서 합류 |
| `02_etl/04_simple_etl.py` | 04번 수동 실행 | 주문 500건을 정제하고 `output/warehouse.db`에 카테고리별 집계 저장 |
| `02_etl/00_connected_dags.py` | `demo_01_extract`만 실행 | `demo_02_transform` - `demo_03_load` 순서로 자동 호출. 총매출 10,000 |
| `03_schedule/05_schedule_catchup_retry.py` | 05번을 켜고 기다리기 | 첫 활성화 시 지난 3일분 처리. 각 실행에서 실패를 2회 재현한 뒤 세 번째 시도에 성공 |
| `04_mlops/07_csv_auto.py` | 8501에서 iris 예제로 학습 | Airflow에서 태스크 3개 실행, 5000에서 MLflow 실험 확인, 8501에서 예측 |

- 00번은 `~/airflow_demo_data/`에 파일 공유. 마지막 DAG가 성공한 후 다시 시작
- 04번은 Airflow 가상환경에 pandas와 NumPy를 설치. 기본 결과 폴더는 `airflow-practice/output/`
- 05번은 일 단위 처리 기간을 지정할 수 있도록 UTC 자정 기준 `CronDataIntervalTimetable`을 명시, 실습 종료 후 05번은 일시정지
- 07번은 Airflow UI에서 데이터 입력 후 진행

### 새 터미널에서 DAG 목록 확인하기 (A)

`start.sh`가 내보낸 환경변수는 새 터미널에서 자동 적용되지 않음. 저장소 최상위에서 아래 명령 사용.

```bash
cd airflow-practice
source .venv-airflow/bin/activate
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow config get-value core dags_folder
airflow dags list
airflow dags list-import-errors
```

### 화면 열기

첫 설치 이후, 터미널에 Airflow API 연결 및 DAG 등록을 확인했습니다가 표시되면 PORTS 탭에서 8501 열기(터미널 계속 열어 두기)

| 포트 | 서비스 | 역할 |
|---|---|---|
| 8501 | Streamlit | 학습 파일 업로드, 실행 상태 확인, 결과 조회, 예측 |
| 8080 | Airflow | 실행 순서, 태스크별 성공 여부와 로그 확인 |
| 5000 | MLflow | 실험 조건, 성능 지표 및 모델 비교 |

포트는 Private으로 유지, Streamlit 서버가 같은 환경의 Airflow 관리 계정으로 API를 호출

## 2. Streamlit에서 CSV 분류 실습

1. ① 학습 데이터에서 최대 깊이를 5로 지정. 학습용 예제 CSV 다운로드로 받은 파일을 올리거나 iris 예제로 학습을 선택
2. 접수, 실행 중, 완료 메시지 확인(3초 마다 자동 조회)
3. ② 학습 결과에서 정확도, Macro F1, 혼동행렬과 변수 중요도 확인
4. MLflow - Experiments - CSV_Classification에서 `RF_depth_5`열기. MLflow Run ID 결과 화면과 비교, `airflow_run_id` 태그에서 어느 DAG 실행인지 확인
5. ③ 새 데이터 예측에서 iris 예제를 선택하거나 `iris_predict.csv`를 업로드. 예측 실행 클릭-> `prediction`과 `max_probability` 열이 붙은 CSV 결과

## 3. CSV업로드

| 구분 | 학습용 | 예측용 |
|---|---|---|
| target | 이름을 `target`으로 지정 | `target` 제외 |
| 입력 열 | 결측치가 없는 숫자형 열 1개 이상 | 학습과 동일한 이름 및 단위. 순서는 변경 가능 |
| 행 수 | 정답 종류 2개 이상, 종류별 최소 5행 | 1행 이상 |

- UTF-8, 쉼표 구분, 첫 행에 중복 없는 열 이름 사용(업로드 한도는 파일당 10MB)
- 출력 열 이름 `prediction`, `max_probability`는 비워 두기.

- 아래 코드는 기존 CSV에서 5행을 먼저 떼어 예측 실습용으로 만들며. 원본에 `target` 열이 있어야 함

```python
import pandas as pd

df = pd.read_csv("data.csv")
new = df.sample(n=5, random_state=42)
df.drop(index=new.index).to_csv("train.csv", index=False)
new.drop(columns="target").to_csv("predict.csv", index=False)
```

## 4. 자동 실행 원리

| 파일 | 확인할 코드 |
|---|---|
| `app.py` | 학습용 업로더에 연결한 `on_change=on_upload`와 상태 갱신을 담당하는 `st.fragment` |
| `csv_data.py` | 입력 검사, 데이터 식별자 계산, 실행별 결과 경로 지정 |
| `airflow_api.py` | 로컬 Airflow 인증, DAG 실행 요청과 상태 조회 |
| `dags/04_mlops/07_csv_auto.py` | 실행 요청에서 데이터 식별자와 최대 깊이를 읽어 세 태스크 연결 |
| `pipeline.py` | 80 대 20 계층 분할, Random Forest 학습, MLflow 기록, 결과 게시 |
| `start.sh` | 환경 설치, 서버 실행, DAG 등록 확인 |

- 업로드된 CSV를 검사하고 원본의 SHA-256 해시값으로 파일 보관. 실행 대기 중 새 파일이 들어와도 앞선 실행에는 원래 데이터가 사용.
- Streamlit 서버는 Airflow의 `POST /auth/token`으로 인증한 뒤 `POST /api/v2/dags/07_csv_auto/dagRuns`에 고유 실행 ID, 데이터 식별자와 최대 깊이를 보냄. 인증 정보는 브라우저로 전달하지 않음.
- 실행 중에는 조회만. 브라우저를 새로고침하면 마지막으로 접수한 요청을 복원.
- 파일 삭제 또는 파라미터 변경으로는 추가 학습이 시작되지 않음. 새로 업로드 또는 학습해야 함..
- DAG는 데이터 식별자와 MLflow Run ID를 XCom으로 전달. Streamlit은 현재 요청에 해당하는 결과를 읽고 MLflow에서 해당 모델 로드

### 실습

최대 깊이를 3으로 바꾼 뒤 같은 학습 파일을 다시 업로드, 이후 Airflow의 두 실행과 MLflow의 두 Run을 연결하고 정확도와 Macro F1의 차이를 확인

## Airflow 확인

Airflow UI에 직접 로그인할 때 계정은 `admin`. 비밀번호는 다음 파일에서 확인

```bash
# A
cat airflow-practice/.airflow/simple_auth_manager_passwords.json.generated
# B
cat .airflow/simple_auth_manager_passwords.json.generated
```

# 수업 종료 후 Codespace 중지
