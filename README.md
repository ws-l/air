# Airflow 실습 9개와 CSV 분류 자동화

Python 파일 7개에 DAG 9개, 태스크 29개가 있습니다. 파일 이름과 DAG ID는 원본 그대로입니다. 00번 파일 하나가 DAG 세 개를 정의합니다. 06번은 이번 첨부에 포함되지 않았습니다.

## 1. GitHub Codespaces에서 시작하기

### A. 전체 실습을 새 환경에서 실행

저장소 최상위에 `airflow-practice.zip`을 올립니다. 이미 8080, 5000, 8501을 쓰는 실습 서버가 있다면 해당 터미널에서 Ctrl+C로 종료한 다음 실행하세요. 압축은 처음 한 번만 풀면 됩니다. 기존 서버와 실습 기록은 새 폴더에 복사되지 않습니다.

```bash
unzip airflow-practice.zip
bash airflow-practice/start.sh
```

스크립트가 있는 위치를 기준으로 `airflow-practice/dags/`를 읽습니다. Python 3.12 가상환경 두 개를 만들고 Airflow 3.4.0, MLflow 3.8.1, Streamlit 1.52.2를 시작합니다. 첫 설치에는 패키지 다운로드가 필요합니다. 시작 터미널을 열어 두세요.

### B. 기존 Airflow에 07번만 추가

이미 저장소 바로 아래의 `dags/`를 읽는 Airflow 3.4가 8080에서 실행 중이고, `.airflow/`에서 기본 Simple Auth Manager를 쓰는 경우에만 사용하세요. 압축을 저장소 최상위에 풀고 다음 명령을 실행합니다.

```bash
bash airflow-practice/start.sh --existing
```

이 옵션은 `07_csv_auto.py`만 기존 저장소의 `dags/`에 복사하고 MLflow와 Streamlit을 시작합니다. 다른 6개 파일은 자동으로 복사되지 않습니다. 기존 폴더에 같은 DAG ID가 있는 경우 A를 권장합니다. 같은 DAG를 하위 폴더와 상위 폴더에 중복해서 두지 마세요. 프로젝트 전체를 기존 `dags/` 안에 풀지 마세요.

### 실습 순서와 확인 방법

A로 실행했다면 **PORTS → 8080**을 열고 Airflow에서 `practice` 태그로 검색하세요. 첫 등록에는 시간이 조금 걸릴 수 있습니다. 비활성 상태인 DAG는 실습할 때 켭니다. 세부 로그는 해당 실행에서 태스크를 선택해 확인합니다.

| 폴더와 파일 | 시작 방법 | 확인할 결과 |
|---|---|---|
| `01_basic/01_hello_bash.py` | 01번 수동 실행 | Bash 작업 3개의 실행 순서와 로그. 논리 날짜가 없는 실행은 ‘미지정’ 표시 |
| `01_basic/02_taskflow_xcom.py` | 02번을 n=10으로 실행 | 태스크 간에 전달된 합계·평균·최댓값 |
| `01_basic/03_branching.py` | 03번에서 force_path 선택 | 분기 하나만 실행되고 join에서 합류 |
| `02_etl/04_simple_etl.py` | 04번 수동 실행 | 주문 500건을 정제하고 `output/warehouse.db`에 카테고리별 집계 저장 |
| `02_etl/00_connected_dags.py` | `demo_01_extract`만 실행 | `demo_02_transform` → `demo_03_load` 순서로 자동 호출. 총매출 10,000 |
| `03_schedule/05_schedule_catchup_retry.py` | 05번을 켜고 기다리기 | 첫 활성화 시 지난 3일분 처리. 각 실행에서 실패를 2회 재현한 뒤 세 번째 시도에 성공 |
| `04_mlops/07_csv_auto.py` | 8501에서 붓꽃 예제로 학습 | Airflow에서 태스크 3개 실행, 5000에서 MLflow 실험 확인, 8501에서 예측 |

- 00번은 `~/airflow_demo_data/`에 파일을 공유합니다. 마지막 DAG가 성공한 후 다시 시작하세요. 앞 단계의 성공은 다음 실행을 요청했다는 뜻입니다.
- 04번은 Airflow 가상환경에 pandas와 NumPy를 설치합니다. 기본 결과 폴더는 `airflow-practice/output/`입니다.
- 05번은 일 단위 처리 기간을 가르칠 수 있도록 UTC 자정 기준 `CronDataIntervalTimetable`을 명시했습니다. 실습 종료 후 05번을 일시정지하세요.
- 07번은 앞선 실습이 완료된 뒤 진행하는 것을 권장합니다. Streamlit이 전달하는 데이터 식별자가 필요합니다. Airflow UI에서 입력 없이 직접 실행하면 실패합니다.

### 새 터미널에서 DAG 목록 확인하기 (A)

`start.sh`가 내보낸 환경변수는 새 터미널에서 자동 적용되지 않습니다. 저장소 최상위에서 아래 명령을 사용하세요.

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

첫 설치가 끝나고 터미널에 **Airflow API 연결 및 DAG 등록을 확인했습니다**가 표시되면 **PORTS** 탭에서 8501을 여세요. 터미널을 계속 열어 두세요. 포트가 보이지 않으면 Forward a Port로 추가하세요.

| 포트 | 서비스 | 역할 |
|---|---|---|
| **8501** | Streamlit | 학습 파일 업로드, 실행 상태 확인, 결과 조회, 예측 |
| 8080 | Airflow | 실행 순서, 태스크별 성공 여부와 로그 확인 |
| 5000 | MLflow | 실험 조건, 성능 지표 및 모델 비교 |

개인별 Codespace 하나를 사용하는 수업용 구성입니다. **포트는 Private으로 유지하세요.** Streamlit 서버가 같은 환경의 Airflow 관리 계정으로 API를 호출합니다. 여러 사용자가 함께 쓰는 공개 서버로 배포하지 마세요. 로그인 정보와 학습 자료가 든 `.airflow/`, `runtime/` 폴더는 저장소에 커밋하지 마세요.

## 2. Streamlit에서 CSV 분류 실습

1. **① 학습 데이터**에서 최대 깊이를 5로 둡니다. **학습용 예제 CSV 다운로드**로 받은 파일을 올리거나 **붓꽃 예제로 학습**을 선택하세요. 두 동작 중 하나만 하면 됩니다.
2. 접수, 실행 중, 완료 메시지를 확인하세요. 대기 중에는 약 3초마다 상태를 자동 조회합니다. Airflow의 `07_csv_auto` 화면에서 `validate_csv`, `train_and_log`, `publish_result`를 확인할 수 있습니다.
3. **② 학습 결과**에서 정확도, Macro F1, 혼동행렬과 변수 중요도를 확인합니다. 혼동행렬의 행은 정답이고 열은 예측입니다.
4. **MLflow → Experiments → CSV_Classification**에서 `RF_depth_5`를 엽니다. MLflow Run ID를 결과 화면과 비교하고 `airflow_run_id` 태그에서 어느 DAG 실행으로 만들어진 모델인지 확인하세요.
5. **③ 새 데이터 예측**에서 붓꽃 예제를 선택하거나 `iris_predict.csv`를 올립니다. **예측 실행**을 누르면 `prediction`과 `max_probability` 열이 붙은 CSV를 내려받을 수 있습니다. 이 탭에서는 재학습이 일어나지 않습니다.

**실행 확인값**　기본값으로 붓꽃 150행을 품종 비율에 맞춰 학습 120행, 평가 30행으로 분할했습니다. 평가 30행 중 28행을 맞혀 정확도 93.3%, Macro F1 0.933을 기록했습니다. 각 품종의 F1을 같은 비중으로 평균한 값이 Macro F1입니다.

## 3. 직접 준비한 CSV로 바꾸기

| 구분 | 학습용 | 예측용 |
|---|---|---|
| 정답 열 | 이름이 정확히 `target`인 열 1개 | `target` 제외 |
| 입력 열 | 결측치가 없는 숫자형 열 1개 이상 | 학습과 동일한 이름 및 단위. 순서는 변경 가능 |
| 행 수 | 정답 종류 2개 이상, 종류별 최소 5행 | 1행 이상 |

- UTF-8, 쉼표 구분, 첫 행에 중복 없는 열 이름을 사용하세요. 업로드 한도는 파일당 10MB입니다.
- 학번, 고객 ID, 정답을 그대로 알 수 있는 열은 제거하세요. 출력 열 이름 `prediction`, `max_probability`는 비워 두세요.
- 정답은 문자와 숫자 모두 가능합니다. 입력 변수에 문자가 있다면 사전에 인코딩하세요.
- 앞서 Colab에서 만든 유방암 예제도 `df.to_csv("data.csv", index=False)`로 내보내면 그대로 사용할 수 있습니다. 이때는 같은 변수들로 만든 예측용 CSV를 사용하세요.
- 아래 코드는 **기존 CSV에서 5행을 먼저 떼어** 예측 실습용으로 만듭니다. 원본에 `target` 열이 있어야 합니다.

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

- 업로드된 CSV를 검사하고 원본의 SHA-256 해시값으로 파일을 보관합니다. 실행 대기 중 새 파일이 들어와도 앞선 실행에는 원래 데이터가 사용됩니다.
- Streamlit 서버는 Airflow의 `POST /auth/token`으로 인증한 뒤 `POST /api/v2/dags/07_csv_auto/dagRuns`에 고유 실행 ID, 데이터 식별자와 최대 깊이를 보냅니다. 인증 정보는 브라우저로 전달하지 않습니다.
- 실행 중에는 조회만 합니다. 브라우저를 새로고침하면 마지막으로 접수한 요청을 복원합니다. 네트워크 오류 후 **같은 요청 재시도**를 눌러도 동일한 실행 ID를 사용합니다.
- 파일을 삭제하거나 최대 깊이를 바꾸는 것만으로는 추가 학습이 시작되지 않습니다. 같은 CSV를 의도적으로 다시 올리거나 예제 학습 버튼을 다시 누르면 새 실험입니다.
- DAG는 데이터 식별자와 MLflow Run ID를 XCom으로 전달합니다. Streamlit은 현재 요청에 해당하는 결과를 읽고 MLflow에서 해당 모델을 불러옵니다. 결과가 준비되기 전에는 이전 모델의 예측을 표시하지 않습니다.

### 비교 과제

최대 깊이를 3으로 바꾼 뒤 같은 학습 파일을 다시 올려 보세요. Airflow의 두 실행과 MLflow의 두 Run을 연결하고 정확도와 Macro F1의 차이를 확인하세요. 모델 선정이 목적이라면 검증 데이터나 교차검증으로 깊이를 정하고 별도로 보관한 테스트 데이터로 최종 성능을 평가하세요.

## 5. 문제 해결과 종료

| 증상 | 확인할 점 |
|---|---|
| 실행 요청이 거절됨 | 8080번 서버와 07_csv_auto 활성화 여부를 확인한 뒤 **같은 요청 재시도**를 누릅니다. 여러 DAG가 동시에 시작됐다면 앞선 실습이 끝난 후 다시 시도하세요. |
| 인증 오류 | 기존 실습의 Simple Auth Manager와 `AIRFLOW_HOME` 경로를 확인합니다. A에서는 `airflow-practice/.airflow`, B에서는 기본적으로 저장소 최상위의 `.airflow`를 사용합니다. |
| 수동 실행 시 입력 오류 | 이 DAG는 Streamlit에서 전달하는 데이터 식별자가 필요합니다. 학습용 탭에서 CSV를 올리세요. |
| 완료되지 않음 | Airflow의 실패한 작업 Logs와 `airflow-practice/runtime/logs/`를 확인하세요. 5000번 MLflow 서버도 실행 중이어야 합니다. |
| 포트가 이미 사용 중 | 이전 실습의 시작 터미널에서 Ctrl+C를 누릅니다. 기존 수업용 Airflow가 남아 있다면 B로 실행합니다. |

Airflow UI에 직접 로그인할 때 계정은 `admin`입니다. 비밀번호가 필요하면 새 터미널에서 다음 중 실행 방식에 맞는 명령 하나를 사용하세요. 화면을 공유할 때는 비밀번호를 노출하지 마세요.

```bash
# A
cat airflow-practice/.airflow/simple_auth_manager_passwords.json.generated
# B
cat .airflow/simple_auth_manager_passwords.json.generated
```

종료할 때 시작 터미널에서 **Ctrl+C**를 누르세요. B에서는 기존 Airflow가 계속 실행됩니다. 다시 시작할 때는 압축 해제 없이 같은 시작 명령만 실행합니다. 수업이 끝나면 Codespace도 중지하세요.

## 데이터와 참고 자료

- R. Fisher, [Iris](https://doi.org/10.24432/C56C76), UCI Machine Learning Repository, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). 학습용 파일은 [scikit-learn의 보정본](https://scikit-learn.org/stable/modules/generated/sklearn.datasets.load_iris.html)에서 열 이름을 단순화하고 품종을 문자열로 표시했습니다. 길이 단위는 cm입니다. 예측용 5행은 실습을 위해 별도로 만든 예시입니다.
- [Airflow 로컬 실행](https://airflow.apache.org/docs/apache-airflow/stable/start/local.html) · [MLflow Tracking](https://mlflow.org/docs/latest/ml/tracking/) · [Streamlit CSV 업로드](https://docs.streamlit.io/develop/api-reference/widgets/st.file_uploader) · [Codespaces 포트 전달](https://docs.github.com/en/codespaces/developing-in-a-codespace/forwarding-ports-in-your-codespace)
- [Airflow Simple Auth Manager 인증](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/auth-manager/simple/token.html) · [Streamlit 주기적 갱신](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
