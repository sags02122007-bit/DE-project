#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/.." && pwd)
bash "$root/spark/submit.sh" "$here/edge_cases.py"
for name in customers products product_categories order_items; do
  echo "SNAPSHOT $name"
  bash "$root/spark/raw/$name/$name.sh"
done
if (($# == 0)); then
  set -- 2026-03-05 2026-03-06
fi
for load_date in "$@"; do
  # Two identical runs prove that reloading the same date does not duplicate rows.
  bash "$here/run_check.sh" --load-date "$load_date"
  bash "$here/run_check.sh" --load-date "$load_date"
done
