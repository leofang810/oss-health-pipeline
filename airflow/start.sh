#!/bin/bash
# Starts Airflow in Docker. Run from the project root:  bash airflow/start.sh
set -euo pipefail

# Gives the container only this project's AWS login, not every login saved on the laptop.
CREDENTIALS="$HOME/.oss-health/aws_credentials"
mkdir -p "$(dirname "$CREDENTIALS")"
KEY_ID=$(aws configure get aws_access_key_id --profile oss-health)
SECRET=$(aws configure get aws_secret_access_key --profile oss-health)
(umask 077; printf '[oss-health]\naws_access_key_id = %s\naws_secret_access_key = %s\n' \
  "$KEY_ID" "$SECRET" > "$CREDENTIALS")

[[ -f "$HOME/.snowflake/oss_health_key.p8" ]] || { echo "Snowflake key not found"; exit 1; }

docker compose -f airflow/docker-compose.yaml up --build --detach
echo "Airflow is starting. In a minute or two, open http://localhost:8080"
