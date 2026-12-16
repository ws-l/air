"""Airflow가 세 번에 나누어 호출하는 분류 실습 코드."""
import json
import sys
from datetime import datetime, timezone

from csv_data import OUT, TRACKING, fingerprint, read_csv, result_path, save_bytes


def validate(data_id):
    raw = (OUT / f"{data_id}.csv").read_bytes()
    if fingerprint(raw) != data_id:
        raise ValueError("업로드 이후 CSV 내용이 달라졌습니다.")
    df = read_csv(raw)
    print(f"총 {len(df)}행, 정답 {df.target.nunique()}종")
    return data_id


def train(data_id, max_depth, job_id):
    import mlflow.sklearn
    import sklearn
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.metrics import accuracy_score, confusion_matrix, f1_score
    from sklearn.model_selection import train_test_split

    df = read_csv((OUT / f"{data_id}.csv").read_bytes())
    X, y = df.drop(columns="target"), df["target"].astype(str)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    params = dict(n_estimators=100, max_depth=int(max_depth), random_state=42)
    mlflow.set_tracking_uri(TRACKING)
    mlflow.set_experiment("CSV_Classification")
    with mlflow.start_run(run_name=f"RF_depth_{max_depth}") as run:
        model = RandomForestClassifier(**params)
        model.fit(X_train, y_train)
        pred = model.predict(X_test)
        metrics = {
            "accuracy": accuracy_score(y_test, pred),
            "f1_macro": f1_score(y_test, pred, average="macro", zero_division=0),
        }
        mlflow.log_params(params)
        mlflow.log_params({"train_rows": len(X_train), "test_rows": len(X_test)})
        mlflow.log_metrics(metrics)
        mlflow.set_tag("data_sha256", data_id)
        mlflow.set_tag("airflow_run_id", job_id)
        mlflow.log_dict({
            "labels": model.classes_.tolist(),
            "matrix": confusion_matrix(y_test, pred, labels=model.classes_).tolist(),
        }, "confusion.json")
        info = mlflow.sklearn.log_model(
            model, name="model", input_example=X_train.head(2),
            pip_requirements=[f"scikit-learn=={sklearn.__version__}", "pandas==2.2.3",
                              "numpy==2.3.5", "cloudpickle==3.1.3"],
        )
        mlflow.set_tag("model_uri", info.model_uri)
        print(metrics)
        return run.info.run_id


def publish(run_id):
    import mlflow.sklearn

    mlflow.set_tracking_uri(TRACKING)
    run = mlflow.get_run(run_id)
    if run.info.status != "FINISHED":
        raise RuntimeError("MLflow 기록이 정상적으로 끝나지 않았습니다.")
    # 저장된 모델과 혼동행렬을 다시 읽을 수 있는지 확인한 뒤 결과를 공개한다.
    uri = run.data.tags["model_uri"]
    model = mlflow.sklearn.load_model(uri)
    confusion = mlflow.artifacts.load_dict(f"runs:/{run_id}/confusion.json")
    result = {
        "run_id": run_id,
        "airflow_run_id": run.data.tags["airflow_run_id"],
        "published_at": datetime.now(timezone.utc).isoformat(),
        "data_id": run.data.tags["data_sha256"],
        "model_uri": uri,
        "params": run.data.params,
        "metrics": run.data.metrics,
        "features": model.feature_names_in_.tolist(),
        "importance": model.feature_importances_.tolist(),
        "confusion": confusion,
    }
    save_bytes(result_path(result["airflow_run_id"]), json.dumps(result, ensure_ascii=False).encode("utf-8"))
    return run_id


if __name__ == "__main__":
    command, *args = sys.argv[1:]
    functions = {"validate": validate, "train": train, "publish": publish}
    # 마지막 한 줄만 Airflow XCom에 전달한다.
    print(functions[command](*args))
