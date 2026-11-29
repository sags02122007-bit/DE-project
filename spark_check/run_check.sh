#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/.." && pwd)
load_date=
log_file="$here/checks.log"
while (($#)); do
  case "$1" in
    --load-date) load_date=${2:?}; shift 2 ;;
    --log-file) log_file=${2:?}; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done
: "${load_date:?Use --load-date YYYY-MM-DD}"
run_id="$(date -u +%Y%m%dT%H%M%S)-$$"
snapshot="$root/.spark-checks/$run_id.json"
args=(--load-date "$load_date" --run-id "$run_id" --log-file "$log_file" --snapshot-file "$snapshot")
bash "$root/spark/submit.sh" "$here/check.py" "${args[@]}" --snapshot-only
for job in raw/orders raw/payments raw/events staging/stg_orders staging/stg_payments \
           intermediate/int_orders_with_payments marts/fct_orders; do
  name=${job##*/}
  echo "RUN $run_id load_date=$load_date job=$job"
  bash "$root/spark/$job/$name.sh" --load-date "$load_date"
done
bash "$root/spark/submit.sh" "$here/check.py" "${args[@]}"
