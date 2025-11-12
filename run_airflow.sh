#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="/mnt/f/Дз/Інженерія даних/ІДЗ"
VENV_PATH="$PROJECT_DIR/venv"
ENV_FILE="$PROJECT_DIR/.env"
AIRFLOW_HOME="$PROJECT_DIR/airflow"

if [[ ! -d "$VENV_PATH" ]]; then
  echo "Virtual environment not found at $VENV_PATH" >&2
  exit 1
fi

if [[ ! -f "$ENV_FILE" ]]; then
  echo ".env file not found at $ENV_FILE" >&2
  exit 1
fi

source "$VENV_PATH/bin/activate"

set -a
source "$ENV_FILE"
set +a

export AIRFLOW_HOME

airflow webserver --port 8080 &
airflow scheduler
