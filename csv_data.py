"""Streamlit과 Airflow가 같은 CSV 규칙을 사용한다."""
import csv
import hashlib
import io
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "runtime"
OUT.mkdir(exist_ok=True)
LAST_REQUEST = OUT / "last_request.json"
TRACKING = "http://127.0.0.1:5000"


def result_path(job_id):
    # UI와 DAG가 같은 실행에 해당하는 결과만 읽을 수 있게 한다.
    return OUT / ("result_" + hashlib.sha256(job_id.encode()).hexdigest() + ".json")


def fingerprint(raw):
    return hashlib.sha256(raw).hexdigest()


def save_bytes(path, raw):
    # 파일을 다 쓴 뒤 교체해 다른 프로세스가 중간 상태를 읽지 않게 한다.
    tmp = path.with_suffix("." + uuid4().hex + ".tmp")
    tmp.write_bytes(raw)
    tmp.replace(path)


def read_csv(raw, features=None):
    """features가 없으면 학습용, 있으면 예측용 CSV를 확인한다."""
    try:
        text = raw.decode("utf-8-sig")
        header = next(csv.reader(io.StringIO(text)))
        if not header or not all(c.strip() for c in header) or len(set(header)) != len(header):
            raise ValueError("첫 줄의 열 이름이 비어 있거나 중복되어 있습니다.")
        df = pd.read_csv(io.StringIO(text), dtype={"target": "string"})
    except (UnicodeDecodeError, csv.Error, StopIteration, pd.errors.ParserError,
            pd.errors.EmptyDataError) as exc:
        raise ValueError("쉼표로 구분된 UTF-8 CSV 파일을 선택하세요.") from exc
    if df.empty or not isinstance(df.index, pd.RangeIndex):
        raise ValueError("데이터가 없거나 열 개수가 첫 줄과 다릅니다.")
    if features is None:
        if set(df.columns) & {"prediction", "max_probability"}:
            raise ValueError("prediction과 max_probability는 예측 결과에 사용하는 열 이름입니다.")
        if "target" not in df.columns or len(df.columns) < 2:
            raise ValueError("학습 CSV에 정답 열 target과 숫자형 입력 열이 필요합니다.")
        y = df["target"].str.strip()
        if y.isna().any() or y.eq("").any():
            raise ValueError("target에 빈 값이 있습니다.")
        if y.nunique() < 2 or y.value_counts().min() < 5:
            raise ValueError("두 종류 이상의 정답과 종류별 최소 5행이 필요합니다.")
        features = df.drop(columns="target").columns.tolist()
    elif set(df.columns) != set(features):
        raise ValueError("정답 열 없이 다음 입력 열만 사용하세요. " + ", ".join(features))
    try:
        X = df[features].astype(float)
    except (ValueError, TypeError) as exc:
        raise ValueError("모든 입력 열은 숫자여야 합니다. 문자형 열과 ID를 확인하세요.") from exc
    if not np.isfinite(X.to_numpy()).all():
        raise ValueError("입력 열에 빈 값이나 무한대가 있습니다.")
    if "target" in df.columns:
        X["target"] = y
    return X
