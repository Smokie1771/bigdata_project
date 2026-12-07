#!/usr/bin/env bash
# End-to-end run of the pipeline on Onyxia, from a terminal of an Onyxia service started with the
# "Kubernetes admin" role (vscode-pyspark or jupyter-pyspark), at the root of the repository.
#
#   bash src/run_pipeline.sh                 # full run: ingest -> silver -> gold -> verify
#   bash src/run_pipeline.sh silver gold     # restart from a given step (bronze is kept)
#   INGEST_DATE=2026-12-07 bash src/run_pipeline.sh silver   # reprocess an existing bronze partition
#
# Each step is a Kubernetes Job; its logs are saved in logs/<step>.log (execution traces).
set -euo pipefail

cd "$(dirname "$0")/.."
NS="${KUBERNETES_NAMESPACE:?run this from an Onyxia service}"
export BUCKET="${BUCKET:-$NS}"
export INGEST_DATE="${INGEST_DATE:-$(date -u +%F)}"
STEPS=("$@"); [ ${#STEPS[@]} -eq 0 ] && STEPS=(ingest silver gold verify)
mkdir -p logs

log() { echo "[$(date -u +%FT%TZ)] [run] $*"; }

log "namespace=$NS bucket=$BUCKET ingest_date=$INGEST_DATE steps=${STEPS[*]}"

# ---- configuration (ConfigMaps) and temporary S3 credentials (Secret, never printed nor committed)
# The Onyxia "default" profile is the reference when it exists; otherwise the AWS_* variables of the service are used.
PROFILE=(); aws configure list-profiles 2>/dev/null | grep -qx default && PROFILE=(--profile default)
S3_ENDPOINT_URL=$(aws configure get endpoint_url "${PROFILE[@]}" 2>/dev/null || echo "https://$AWS_S3_ENDPOINT")
kubectl create configmap sncf-config --dry-run=client -o yaml \
  --from-literal=BUCKET="$BUCKET" --from-literal=INGEST_DATE="$INGEST_DATE" \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" --from-literal=AWS_S3_ENDPOINT="${S3_ENDPOINT_URL#https://}" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  | kubectl apply -f -
umask 077
aws configure export-credentials "${PROFILE[@]}" --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
kubectl create secret generic s3-credentials --from-env-file=/tmp/s3.env --dry-run=client -o yaml | kubectl apply -f -
rm -f /tmp/s3.env
kubectl create configmap sncf-ingest --from-file=src/ingest/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap sncf-reference --from-file=src/reference/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap sncf-pipeline --from-file=src/pipeline/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap sncf-verify --from-file=src/verify/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap sncf-bench --from-file=src/benchmark/ --dry-run=client -o yaml | kubectl apply -f -

run_job() {  # $1 = step name, $2 = manifest, $3 = job name, $4 = timeout in seconds
  log "step $1: $3"
  kubectl delete job "$3" --ignore-not-found --wait=true >/dev/null
  kubectl apply -f "$2"
  local start=$SECONDS state=""
  until [[ "$state" == *Complete* ]]; do  # stop on success, failure or timeout (kubectl wait only knows one)
    sleep 5
    state=$(kubectl get job "$3" -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
    if [[ "$state" == *Failed* ]] || (( SECONDS - start > $4 )); then
      kubectl logs "job/$3" --all-containers > "logs/$1.log" || true
      log "step $1 FAILED (${state:-timeout}), see logs/$1.log"; grep -v '^\s*at ' "logs/$1.log" | tail -n 30; exit 1
    fi
  done
  kubectl logs "job/$3" --all-containers > "logs/$1.log"
  kubectl get job "$3" -o wide
  log "step $1 OK ($(grep -c . "logs/$1.log") log lines in logs/$1.log)"
}

for s in "${STEPS[@]}"; do
  case "$s" in
    ingest) run_job ingest k8s/10-job-ingest-bronze.yaml sncf-ingest-bronze 300 ;;
    silver) run_job silver k8s/20-job-spark-silver.yaml sncf-spark-silver 1200 ;;
    gold)   run_job gold   k8s/30-job-spark-gold.yaml   sncf-spark-gold 1200 ;;
    verify) run_job verify k8s/40-job-verify-duckdb.yaml sncf-verify-duckdb 600 ;;
    bench)  run_job bench  k8s/50-job-benchmark.yaml    sncf-benchmark 3600 ;;
    *) echo "unknown step $s (ingest|silver|gold|verify|bench)"; exit 2 ;;
  esac
done

log "S3 content:"
aws s3 ls "s3://$BUCKET/sncf-tgv/" --recursive --human-readable --summarize | grep -v '/metadata/\|/data/' || true
log "pipeline finished"
