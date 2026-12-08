#!/usr/bin/env bash
set -eo pipefail

source /usr/cloudberry-db/cloudberry-env.sh
csv=$(mktemp --suffix=.csv /srv/gpfdist/team30/taxi.XXXXXX)
trap 'rm -f -- "$csv"' EXIT
install -m 644 /srv/gpfdist/taxi_small.csv "$csv"

rows=$(awk 'END { print NR - 1 }' "$csv")
printf 'CSV: %s байт, %s строк без заголовка\n' "$(stat -c %s "$csv")" "$rows"
psql -X -w -1 -v ON_ERROR_STOP=1 -h team-05-nn -U team30 -d idp \
    -v csv_rows="$rows" -v uri="gpfdist://team-05-en:8081/team30/${csv##*/}" \
    -f "$(dirname "$0")/taxi.sql"
