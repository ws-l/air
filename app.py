"""Streamlit | CSV 업로드 → Airflow 자동 실행 → 결과 확인 및 새 데이터 예측."""
import json
import os
from datetime import datetime
from uuid import uuid4

import requests
import airflow_api
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

from csv_data import LAST_REQUEST, OUT, ROOT, TRACKING, fingerprint, read_csv, result_path, save_bytes


def url(port):
    name = os.getenv("CODESPACE_NAME")
    domain = os.getenv("GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN", "app.github.dev")
    return f"https://{name}-{port}.{domain}" if name else f"http://localhost:{port}"


@st.cache_resource(show_spinner="MLflow에서 모델을 불러오는 중입니다.")
def load_model(uri):
    import mlflow.sklearn
    mlflow.set_tracking_uri(TRACKING)
    return mlflow.sklearn.load_model(uri)


def choose_csv(kind, label):
    example = (ROOT / "samples" / f"iris_{kind}.csv").read_bytes()
    col1, col2 = st.columns([3, 2], gap="large")
    with col1:
        uploaded = st.file_uploader(label, type="csv", key=kind)
    with col2:
        st.caption("붓꽃 예제로 실습하기")
        use_sample = st.checkbox("예제 CSV 바로 사용", key=f"use_{kind}")
        st.download_button("예제 CSV 다운로드", example, f"iris_{kind}.csv",
                           "text/csv", key=f"download_{kind}")
    if uploaded is not None:
        if use_sample:
            st.caption("업로드한 CSV를 우선 사용합니다.")
        return uploaded.getvalue()
    return example if use_sample else None


def request_training(job):
    """실패한 요청을 다시 보낼 때도 같은 DAG 실행 ID를 사용한다."""
    try:
        airflow_api.trigger(job)
    except (RuntimeError, requests.RequestException) as exc:
        st.session_state["retry_job"] = job
        st.session_state["upload_error"] = (
            str(exc) if isinstance(exc, RuntimeError)
            else "Airflow에 연결할 수 없습니다. 8080번 서버를 확인하고 재시도하세요."
        )
        return
    st.session_state.pop("retry_job", None)
    st.session_state.pop("upload_error", None)
    st.session_state["job"] = job
    st.session_state["phase"] = "queued"
    save_bytes(LAST_REQUEST, json.dumps(job, ensure_ascii=False).encode())


def on_upload(sample=False):
    """파일 업로드 또는 예제 선택 시 호출한다. 화면 갱신은 이 함수를 호출하지 않는다."""
    st.session_state.pop("retry_job", None)
    st.session_state.pop("upload_error", None)
    if sample:
        name = "iris_train.csv"
        raw = (ROOT / "samples" / name).read_bytes()
    else:
        uploaded = st.session_state.get("train")
        if uploaded is None:
            return  # 파일을 지웠을 때는 실행하지 않는다.
        raw, name = uploaded.getvalue(), uploaded.name
    try:
        df = read_csv(raw)
    except ValueError as exc:
        st.session_state["upload_error"] = str(exc)
        return
    data_id = fingerprint(raw)
    save_bytes(OUT / f"{data_id}.csv", raw)
    request_training({
        "id": "csv_" + uuid4().hex, "data_id": data_id, "name": name,
        "depth": st.session_state["depth"], "rows": len(df),
    })


def training_tab():
    st.subheader("학습용 CSV 업로드")
    st.write("파일을 올리면 검사를 거쳐 학습이 자동으로 시작됩니다. "
             "정답 열은 `target`, 나머지는 숫자형으로 준비하세요.")
    a, b = st.columns([3, 2], gap="large")
    with a:
        st.file_uploader("학습용 파일  ·  UTF-8 CSV", type="csv", key="train", on_change=on_upload)
    with b:
        st.number_input("최대 깊이  ·  다음 업로드에 적용", 1, 30, 5, key="depth")
        st.button("붓꽃 예제로 학습", on_click=on_upload, args=(True,), width="stretch")
    if st.session_state.get("upload_error"):
        st.error(st.session_state["upload_error"])
        if "retry_job" in st.session_state:
            st.button("같은 요청 재시도", on_click=request_training,
                      args=(st.session_state["retry_job"],))
    job = st.session_state.get("job")
    if job:
        st.caption("최근 접수한 학습 데이터  ·  처음 5행")
        st.text(f"{job['name']}   /   {job['rows']:,}행   /   최대 깊이 {job['depth']}")
        source = OUT / (job["data_id"] + ".csv")
        if source.exists():
            st.dataframe(pd.read_csv(source, nrows=5), hide_index=True, width="stretch")
    st.download_button("학습용 예제 CSV 다운로드", (ROOT / "samples/iris_train.csv").read_bytes(),
                       "iris_train.csv", "text/csv", on_click="ignore")


def show_status():
    job = st.session_state.get("job")
    if not job:
        return
    phase = st.session_state["phase"]
    if phase in ("queued", "running"):
        try:
            phase = airflow_api.state(job["id"])["state"]
        except (RuntimeError, requests.RequestException):
            st.warning("Airflow와 연결을 다시 시도하고 있습니다. 같은 파일을 다시 올릴 필요가 없습니다.")
            return
        st.session_state["phase"] = phase
        if phase in ("failed", "success"):
            st.rerun()
        if phase == "queued":
            st.info("Airflow가 학습 요청을 접수했습니다. 실행을 기다리고 있습니다.")
        else:
            st.info("Airflow에서 학습 작업을 실행 중입니다. 완료되면 결과가 자동으로 갱신됩니다.")
    elif phase == "success":
        st.success("학습이 완료되었습니다. ② 학습 결과와 ③ 새 데이터 예측을 확인하세요.")
    else:
        st.error("학습이 실패했습니다. Airflow의 07_csv_auto에서 실패한 작업의 로그를 확인하세요.")
    st.caption(f"Airflow  ·  07_csv_auto  /  {job['id']}")


def results_tab(result):
    st.subheader("학습 결과")
    if not result:
        st.info("학습이 성공하면 실행한 모델의 성능이 여기에 표시됩니다.")
        return
    params, scores = result["params"], result["metrics"]
    time = datetime.fromisoformat(result["published_at"]).astimezone(ZoneInfo("Asia/Seoul"))
    st.caption(f"Random Forest  ·  트리 {params['n_estimators']}개  ·  최대 깊이 {params['max_depth']}  "
               f"·  {time:%Y-%m-%d %H:%M:%S} KST  ·  Run ID {result['run_id'][:10]}")
    cols = st.columns(4)
    cols[0].metric("정확도", f"{scores['accuracy']:.1%}", border=True)
    cols[1].metric("Macro F1", f"{scores['f1_macro']:.3f}", border=True)
    cols[2].metric("학습 표본", f"{params['train_rows']}행", border=True)
    cols[3].metric("평가 표본", f"{params['test_rows']}행", border=True)
    a, b = st.columns(2, gap="large")
    with a:
        st.markdown("#### 혼동행렬")
        st.caption("행은 실제 정답, 열은 모델이 예측한 값입니다.")
        cm = result["confusion"]
        table = pd.DataFrame(cm["matrix"], index=cm["labels"], columns=cm["labels"])
        st.dataframe(table, width="stretch")
    with b:
        st.markdown("#### 변수 중요도")
        st.caption("트리 분할에 기여한 정도를 상위 10개까지 표시합니다.")
        imp = pd.DataFrame({"변수": result["features"], "중요도": result["importance"]})
        st.dataframe(imp.nlargest(10, "중요도"), hide_index=True, width="stretch",
                     column_config={"중요도": st.column_config.ProgressColumn(
                         "중요도", min_value=0.0, max_value=1.0, format="%.3f")})
    st.caption(f"MLflow 실험  ·  CSV_Classification　 / 　실행 ID  ·  {result['run_id']}")


def predict_tab(result):
    st.subheader("새 데이터 분류")
    if not result:
        st.info("학습용 CSV를 올리고 학습이 완료될 때까지 기다려 주세요.")
        return
    st.write("정답 열을 제외하고 다음 열을 사용하세요. 입력 열 순서는 자동으로 맞춥니다.")
    st.code(", ".join(result["features"]), language=None)
    raw = choose_csv("predict", "예측용 파일  ·  target 제외")
    if raw is None:
        return
    try:
        X = read_csv(raw, features=result["features"])
    except ValueError as exc:
        st.error(str(exc))
        return
    if st.button("예측 실행", type="primary"):
        try:
            model = load_model(result["model_uri"])
            output = X.copy()
            output["prediction"] = model.predict(X)
            output["max_probability"] = model.predict_proba(X).max(axis=1).round(4)
        except Exception as exc:
            st.error("모델 예측에 실패했습니다. MLflow 서버와 모델 저장 상태를 확인하세요.")
            st.exception(exc)
            return
        st.caption(f"{len(output)}행  ·  prediction은 예측한 종류, max_probability는 해당 종류의 예측 확률입니다.")
        st.dataframe(output, hide_index=True, width="stretch")
        st.download_button("예측 결과 CSV 다운로드", output.to_csv(index=False).encode("utf-8-sig"),
                           "predictions.csv", "text/csv", on_click="ignore")


st.set_page_config(page_title="CSV 분류 실습", page_icon="🌿", layout="wide")
st.markdown("<style>.block-container{max-width:1140px;padding-top:3.8rem}"
            "h1,h2,h3,h4{word-break:keep-all}p{word-break:keep-all}</style>",
            unsafe_allow_html=True)
title, air, ml = st.columns([4, 1, 1], vertical_alignment="center")
title.caption("MLOps 실습　 /　 Scikit-learn")
title.title("CSV 분류 실험실")
air.link_button("Airflow ↗", url(8080), width="stretch")
ml.link_button("MLflow ↗", url(5000), width="stretch")
# 새로고침 후에도 마지막 실행을 조회한다. 여기서는 POST를 보내지 않는다.
if "job" not in st.session_state and LAST_REQUEST.exists():
    st.session_state["job"] = json.loads(LAST_REQUEST.read_text(encoding="utf-8"))
    st.session_state["phase"] = "queued"
job = st.session_state.get("job")
phase = st.session_state.get("phase")
poll = 3 if phase in ("queued", "running") else None
st.fragment(run_every=poll)(show_status)()
result = None
if job and phase == "success":
    path = result_path(job["id"])
    if path.exists():
        result = json.loads(path.read_text(encoding="utf-8"))
    else:
        st.error("해당 실행의 결과 파일을 찾을 수 없습니다. runtime 폴더를 확인하세요.")
tab1, tab2, tab3 = st.tabs(["① 학습 데이터", "② 학습 결과", "③ 새 데이터 예측"])
with tab1:
    training_tab()
with tab2:
    results_tab(result)
with tab3:
    predict_tab(result)
