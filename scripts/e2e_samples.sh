#!/usr/bin/env bash
# End-to-end check on data/samples: Spark -> PostgreSQL load -> freshness check
# -> segment names/shapes -> dbt build.
# Used by CI (.github/workflows/ci.yml).
#
# It WRITES sample rows into public.* of the database the POSTGRES_* variables point to,
# so it refuses to run unless you confirm that database is a throw-away one:
#   E2E_DATABASE_IS_THROWAWAY=1 POSTGRES_PORT=5544 scripts/e2e_samples.sh
set -euo pipefail

if [ "${E2E_DATABASE_IS_THROWAWAY:-}" != "1" ]; then
  echo "Refusing to run: set E2E_DATABASE_IS_THROWAWAY=1 and point POSTGRES_* at a throw-away database." >&2
  exit 2
fi

cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/raw"

# The samples were saved before snapshots were tagged with their area (they cover
# trung_tam); copy them under the names the collector uses today.
python - "$work/raw" <<'PY'
import json, pathlib, sys
for f in sorted(pathlib.Path("data/samples").glob("*.json")):
    snapshot = json.loads(f.read_text(encoding="utf-8"))
    snapshot.setdefault("region", "trung_tam")
    stamp = snapshot["sourceUpdated"].replace("-", "").replace(":", "")
    out = pathlib.Path(sys.argv[1]) / f"hanoi_flow_{snapshot['region']}_{stamp}.json"
    out.write_text(json.dumps(snapshot), encoding="utf-8")
PY

python -m spark_jobs.transform_job --input "$work/raw" --output "$work/curated"
python -m load.postgres_loader --input "$work/curated/clean"
python -m load.quality --max-age-hours 1000000   # samples are old: this only checks the table is not empty
python -m load.segments --raw-dir "$work/raw" --all
(cd dbt && dbt build --profiles-dir . --target-path "$work/dbt-target" --log-path "$work/dbt-logs")
echo "end-to-end check passed"
