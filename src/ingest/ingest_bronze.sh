#!/bin/sh
# Bronze ingestion: download the raw SNCF open data files and store them unchanged in S3.
# Runs inside the Kubernetes Job k8s/10-job-ingest-bronze.yaml (image amazon/aws-cli).
# Raw files are never modified: each run writes under its own ingest_date= prefix,
# together with a manifest (URL, size, SHA-256, download time) that makes the run auditable.
set -eu

: "${BUCKET:?BUCKET is required}"
INGEST_DATE="${INGEST_DATE:-$(date -u +%F)}"
PREFIX="s3://${BUCKET}/sncf-tgv/bronze/ingest_date=${INGEST_DATE}"
API="https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets"
TMP="$(mktemp -d)"
MANIFEST="${TMP}/_manifest.json"

log() { echo "[$(date -u +%FT%TZ)] [ingest] $*"; }

log "namespace=${KUBERNETES_NAMESPACE:-?} pod=${HOSTNAME:-?} bucket=${BUCKET} prefix=${PREFIX}"
printf '{\n  "ingest_date": "%s",\n  "files": [\n' "${INGEST_DATE}" > "${MANIFEST}"

first=1
upload() {
  # $1 = local file, $2 = object name, $3 = source URL, $4 = short source id
  size=$(wc -c < "$1" | tr -d ' ')
  sha=$(sha256sum "$1" | cut -d' ' -f1)
  now=$(date -u +%FT%TZ)
  # Object metadata. Keys must not contain '_': the nginx ingress in front of SeaweedFS drops headers with
  # underscores (x-amz-meta-downloaded_at), which breaks the SigV4 signature (SignatureDoesNotMatch).
  aws s3 cp "$1" "${PREFIX}/$2" --only-show-errors --content-type text/csv \
    --metadata "source=$4,sha256=${sha},downloaded-at=${now}"
  log "uploaded $2 size=${size}B sha256=${sha}"
  [ "$first" -eq 1 ] || printf ',\n' >> "${MANIFEST}"
  first=0
  printf '    {"object": "%s", "source": "%s", "bytes": %s, "sha256": "%s", "downloaded_at": "%s"}' \
    "$2" "$3" "${size}" "${sha}" "${now}" >> "${MANIFEST}"
}

fetch() {
  # $1 = SNCF dataset id, $2 = object name
  url="${API}/$1/exports/csv?delimiter=%3B"
  log "GET ${url}"
  curl -fsSL --retry 3 --retry-delay 5 -o "${TMP}/$2" "${url}"
  upload "${TMP}/$2" "$2" "${url}" "data.sncf.com/$1"
}

fetch regularite-mensuelle-tgv-aqst regularite_mensuelle_tgv.csv
fetch gares-de-voyageurs gares_voyageurs.csv
# Reference table written by the team (station name aliases), shipped in a ConfigMap.
upload /reference/station_aliases.csv station_aliases.csv "git:src/reference/station_aliases.csv" "team-reference"

printf '\n  ]\n}\n' >> "${MANIFEST}"
aws s3 cp "${MANIFEST}" "${PREFIX}/_manifest.json" --only-show-errors --content-type application/json

total=$(aws s3 ls "${PREFIX}/" --recursive | awk '$4 !~ /_manifest/ {s += $3} END {print s}')
log "raw dataset total size = ${total} bytes (limit 1-5 MB)"
aws s3 ls "${PREFIX}/" --recursive
log "done"
