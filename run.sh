#!/bin/sh
set -eu

cd "$(dirname "$0")"
mkdir -p ./output
run_dir=$(mktemp -d "./output/run-$(date +%Y%m%d-%H%M%S)-XXXXXX")

# Let Compose expand OUTPUT_DIR from .env even if the shell has an old value.
unset OUTPUT_DIR
export RUN_ID="${run_dir##*/}"
printf 'Job output directory %s\n' "$run_dir"
exec docker compose up --build --scale "worker=${WORKERS:-5}" "$@"
