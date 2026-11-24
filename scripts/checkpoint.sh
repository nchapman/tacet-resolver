#!/usr/bin/env bash
set -euo pipefail

# Export or restore a compact Postgres checkpoint of tacet-resolver's catalog
# (MusicBrainz + pruned 60s AcoustID fingerprints + import_state watermarks).
#
# Usage:
#   ./scripts/checkpoint.sh export [out_dir] [--acoustid-only] [--runtime-only] [--jobs N]
#   ./scripts/checkpoint.sh restore <in_dir> [--jobs N] [--sync-fpindex]

PG_USER="${POSTGRES_USER:-tacet}"
PG_DB="${POSTGRES_DB:-tacet_resolver}"

usage() {
  cat <<'EOF'
Usage:
  ./scripts/checkpoint.sh export [out_dir] [--acoustid-only] [--runtime-only] [--jobs N]
      Export a parallel zstd-compressed Postgres directory checkpoint.
      --acoustid-only Export only AcoustID tables + import_state watermarks (~27 GB;
                      ideal permanent checkpoint since MusicBrainz is refreshed from
                      fresh JSON dumps).
      --runtime-only  Exclude importer-only staging tables (acoustid_track_mbids,
                      acoustid_track_fingerprints; saves ~7.8 GB). Omit for a full
                      checkpoint that supports daily `tacet-importer acoustid-sync`.
      --jobs N        Parallel pg_dump workers (default: 8).

  ./scripts/checkpoint.sh restore <in_dir> [--jobs N] [--sync-fpindex]
      Restore a checkpoint directory into the running Postgres container.
      --jobs N        Parallel pg_restore workers (default: 8).
      --sync-fpindex  Rebuild acoustid-index from restored fingerprints after restore.
EOF
  exit 1
}

[[ $# -ge 1 ]] || usage
CMD="$1"
shift

case "$CMD" in
  export)
    OUT_DIR="./data/checkpoints/tacet-$(date -u +%Y%m%d-%H%M%S)"
    ACOUSTID_ONLY=false
    RUNTIME_ONLY=false
    JOBS=8

    if [[ $# -gt 0 && "${1:-}" != --* ]]; then
      OUT_DIR="$1"
      shift
    fi
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --acoustid-only) ACOUSTID_ONLY=true; shift ;;
        --runtime-only) RUNTIME_ONLY=true; shift ;;
        --jobs) JOBS="$2"; shift 2 ;;
        *) echo "Unknown option: $1" >&2; usage ;;
      esac
    done

    mkdir -p "$OUT_DIR"
    ABS_OUT="$(cd "$OUT_DIR" && pwd)"
    CONTAINER_TMP="/tmp/tacet-checkpoint-export"

    SCOPE_ARGS=()
    if [[ "$ACOUSTID_ONLY" == "true" ]]; then
      SCOPE_ARGS+=(-t public.acoustid_fingerprints -t public.import_state)
      if [[ "$RUNTIME_ONLY" != "true" ]]; then
        SCOPE_ARGS+=(-t public.acoustid_track_mbids -t public.acoustid_track_fingerprints)
      fi
    elif [[ "$RUNTIME_ONLY" == "true" ]]; then
      SCOPE_ARGS+=(--exclude-table-data=public.acoustid_track_mbids)
      SCOPE_ARGS+=(--exclude-table-data=public.acoustid_track_fingerprints)
    fi

    echo "==> Exporting Postgres checkpoint to ${ABS_OUT} (jobs=${JOBS}, acoustid_only=${ACOUSTID_ONLY}, runtime_only=${RUNTIME_ONLY})..."
    docker compose exec -T postgres sh -lc "rm -rf '${CONTAINER_TMP}' && mkdir -p '${CONTAINER_TMP}'"
    docker compose exec -T postgres pg_dump \
      -U "$PG_USER" \
      -d "$PG_DB" \
      -Fd \
      -j "$JOBS" \
      --compress=zstd:3 \
      --no-owner \
      --no-acl \
      "${SCOPE_ARGS[@]}" \
      -f "$CONTAINER_TMP"

    docker compose cp "postgres:${CONTAINER_TMP}/." "$ABS_OUT/"
    docker compose exec -T postgres rm -rf "$CONTAINER_TMP"

    {
      echo "created_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      echo "git_commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
      echo "acoustid_only=${ACOUSTID_ONLY}"
      echo "runtime_only=${RUNTIME_ONLY}"
      echo ""
      echo "=== import_state ==="
      docker compose exec -T postgres psql -U "$PG_USER" -d "$PG_DB" -At -c \
        "SELECT source || '=' || watermark FROM import_state ORDER BY source;"
      echo ""
      echo "=== table_sizes ==="
      docker compose exec -T postgres psql -U "$PG_USER" -d "$PG_DB" -c \
        "SELECT relname, n_live_tup AS est_rows, pg_size_pretty(pg_total_relation_size(relid)) AS size FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC;"
    } > "${ABS_OUT}/MANIFEST.txt"

    echo "==> Checkpoint export complete: ${ABS_OUT}"
    du -sh "$ABS_OUT"
    ;;

  restore)
    [[ $# -ge 1 ]] || usage
    IN_DIR="$1"
    shift
    JOBS=8
    SYNC_FPINDEX=false

    while [[ $# -gt 0 ]]; do
      case "$1" in
        --jobs) JOBS="$2"; shift 2 ;;
        --sync-fpindex) SYNC_FPINDEX=true; shift ;;
        *) echo "Unknown option: $1" >&2; usage ;;
      esac
    done

    [[ -d "$IN_DIR" && -f "${IN_DIR}/toc.dat" ]] || {
      echo "Error: ${IN_DIR} is not a valid pg_dump directory checkpoint (missing toc.dat)" >&2
      exit 1
    }

    ABS_IN="$(cd "$IN_DIR" && pwd)"
    CONTAINER_TMP="/tmp/tacet-checkpoint-restore"

    echo "==> Copying checkpoint ${ABS_IN} into postgres container..."
    docker compose exec -T postgres sh -lc "rm -rf '${CONTAINER_TMP}' && mkdir -p '${CONTAINER_TMP}'"
    docker compose cp "${ABS_IN}/." "postgres:${CONTAINER_TMP}/"

    echo "==> Restoring into ${PG_DB} (jobs=${JOBS})..."
    docker compose exec -T postgres pg_restore \
      -U "$PG_USER" \
      -d "$PG_DB" \
      -j "$JOBS" \
      --clean \
      --if-exists \
      --no-owner \
      --no-acl \
      "$CONTAINER_TMP"

    docker compose exec -T postgres rm -rf "$CONTAINER_TMP"
    docker compose exec -T postgres psql -U "$PG_USER" -d "$PG_DB" -c "ANALYZE;"

    if [[ "$SYNC_FPINDEX" == "true" ]]; then
      echo "==> Rebuilding acoustid-index from restored fingerprints..."
      docker compose --profile import run --rm importer sync-fpindex --full --batch-size 4000
    fi

    echo "==> Checkpoint restore complete."
    ;;

  *)
    usage
    ;;
esac
