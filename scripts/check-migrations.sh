#!/usr/bin/env bash
# Fails if any migration declares a floating/decimal column type (docs/PLAN.md §4.4).
set -euo pipefail
dir="${1:-migrations}"
hits=$(grep -HnEi '\b(numeric|decimal|real|double|float[0-9]*)\b' "$dir"/*.sql | grep -vE '^[^:]+:[0-9]+:[[:space:]]*--' || true)
if [[ -n "$hits" ]]; then
  echo "float/decimal types are banned in migrations; money is BIGINT cents:" >&2
  echo "$hits" >&2
  exit 1
fi
echo "migrations ok: no float/decimal types"
