from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

try:
    import firebase_admin
    from firebase_admin import credentials, db
except ImportError as exc:  # pragma: no cover
    raise AirflowException(
        "Пакет firebase_admin відсутній у середовищі. "
        "Встановіть його перед запуском DAG, напр. 'pip install firebase-admin'."
    ) from exc

_FIREBASE_APP: firebase_admin.App | None = None
_APP_LOCK = threading.Lock()


def _require_env(var_name: str) -> str:
    value = os.getenv(var_name)
    if not value:
        raise AirflowException(f"Змiнна середовища {var_name} обов'язкова для роботи DAG.")
    return value


def _ensure_firebase_app() -> firebase_admin.App:
    global _FIREBASE_APP
    if _FIREBASE_APP is not None:
        return _FIREBASE_APP
    with _APP_LOCK:
        if _FIREBASE_APP is not None:
            return _FIREBASE_APP
        service_account_file = Path(_require_env("FIREBASE_SERVICE_ACCOUNT_JSON"))
        database_url = _require_env("FIREBASE_DATABASE_URL")
        if not service_account_file.exists():
            raise AirflowException(
                f"Файл сервісного акаунта не знайдено: {service_account_file}"
            )
        if firebase_admin._apps:  # type: ignore[attr-defined]
            _FIREBASE_APP = firebase_admin.get_app()
        else:
            cred = credentials.Certificate(str(service_account_file))
            _FIREBASE_APP = firebase_admin.initialize_app(cred, {"databaseURL": database_url})
        return _FIREBASE_APP


def _parse_date(value: str, field_name: str) -> datetime:
    try:
        return datetime.strptime(value, "%Y-%m-%d")
    except (TypeError, ValueError) as exc:
        raise AirflowException(
            f"Невірний формат {field_name!r}: очікується YYYY-MM-DD, отримано {value!r}"
        ) from exc


def download_prices(**context: Any) -> Dict[str, Any]:
    params = context.get("params", {})
    start_date = params.get("start_date")
    end_date = params.get("end_date")
    history_root = params.get("history_root") or os.getenv(
        "FIREBASE_HISTORY_ROOT", "exchange_rates/history"
    )

    start_dt = _parse_date(start_date, "start_date")
    end_dt = _parse_date(end_date, "end_date")
    if end_dt < start_dt:
        raise AirflowException("end_date не може бути раніше start_date.")

    app = _ensure_firebase_app()
    history_ref = db.reference(history_root, app=app)

    results: Dict[str, Any] = {}
    current = start_dt
    while current <= end_dt:
        date_key = current.strftime("%Y-%m-%d")
        snapshot = history_ref.child(date_key).get()
        if snapshot is not None:
            results[date_key] = snapshot
        current += timedelta(days=1)

    if not results:
        raise AirflowException(
            "Дані за вказаний період не знайдено у Firebase. Перевірте діапазон дат."
        )
    return results


def save_prices(**context: Any) -> Dict[str, Any]:
    ti = context["ti"]
    prices: Dict[str, Any] = ti.xcom_pull(task_ids="download_prices")
    if not isinstance(prices, dict):
        raise AirflowException("Не вдалося отримати дані з таски download_prices.")

    params = context.get("params", {})
    output_dir = params.get("output_dir")
    if not output_dir:
        project_root = Path(__file__).resolve().parents[1]
        output_dir = str(project_root / "data" / "prices")

    target_path = Path(output_dir)
    target_path.mkdir(parents=True, exist_ok=True)

    saved_files = []
    for date_key, payload in prices.items():
        target_file = target_path / f"{date_key}.json"
        with target_file.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
        saved_files.append(str(target_file))

    return {"saved_files": saved_files, "records": len(prices)}


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
}

with DAG(
    dag_id="process_prices",
    description="Завантаження курсів валют з Firebase та збереження локально.",
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    params={
        "start_date": "2024-01-01",
        "end_date": "2024-01-02",
        "history_root": "exchange_rates/history",
        "output_dir": str((Path(__file__).resolve().parents[1] / "data" / "prices")),
    },
) as dag:
    download_task = PythonOperator(
        task_id="download_prices",
        python_callable=download_prices,
        provide_context=True,
    )

    save_task = PythonOperator(
        task_id="save_prices",
        python_callable=save_prices,
        provide_context=True,
    )

    download_task >> save_task
