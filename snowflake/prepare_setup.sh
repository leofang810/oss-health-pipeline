#!/bin/bash
# Creates the pipeline's Snowflake key, then copies the finished setup.sql to the clipboard.
# Run from the project root on a Mac:  bash snowflake/prepare_setup.sh
set -euo pipefail

KEY="$HOME/.snowflake/oss_health_key.p8"   # outside the project, so Git can't pick it up

mkdir -p "$(dirname "$KEY")"
if [[ ! -f "$KEY" ]]; then
  (umask 077; openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -inform PEM -nocrypt -out "$KEY")
  echo "created key: $KEY"
fi

PUBLIC_KEY=$(openssl rsa -in "$KEY" -pubout 2>/dev/null | grep -v "PUBLIC KEY" | tr -d '\n')

SQL=$(sed "s|{{PUBLIC_KEY}}|$PUBLIC_KEY|" snowflake/setup.sql)
printf '%s\n' "$SQL" | pbcopy
echo "COPIED: paste it into a Snowflake SQL file and choose Run All"
