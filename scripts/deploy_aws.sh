#!/usr/bin/env bash
# Deploy and run the full pipeline on AWS.
#   Requires: AWS CLI v2 configured (aws configure), and data/raw/Tweets.csv.
#   Usage:    ./scripts/deploy_aws.sh [stack-name] [region]
#   Teardown: ./scripts/teardown_aws.sh [stack-name] [region]
set -euo pipefail

STACK="${1:-airline-sentiment}"
REGION="${2:-us-east-1}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export AWS_DEFAULT_REGION="$REGION"

echo "==> Deploying CloudFormation stack '$STACK' in $REGION"
aws cloudformation deploy \
  --stack-name "$STACK" \
  --template-file "$ROOT/infra/cloudformation.yaml" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides ProjectName="$STACK"

out() { aws cloudformation describe-stacks --stack-name "$STACK" \
          --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
BUCKET="$(out BucketName)"; JOB="$(out GlueJobName)"; WG="$(out AthenaWorkGroup)"
echo "    bucket=$BUCKET job=$JOB workgroup=$WG"

echo "==> Uploading raw data and Glue script"
aws s3 cp "$ROOT/data/raw/Tweets.csv" "s3://$BUCKET/raw/tweets/Tweets.csv"
aws s3 cp "$ROOT/glue_jobs/transform_tweets.py" "s3://$BUCKET/scripts/transform_tweets.py"

echo "==> Running Glue job"
RUN_ID="$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text)"
while true; do
  STATE="$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN_ID" --query JobRun.JobRunState --output text)"
  echo "    $STATE"
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|ERROR|TIMEOUT|STOPPED) echo "Glue job $STATE"; exit 1 ;;
  esac
  sleep 20
done

athena() {  # run one SQL file in Athena and wait for it
  local sql; sql="$(sed "s/\${BUCKET}/$BUCKET/g" "$1")"
  local qid; qid="$(aws athena start-query-execution --work-group "$WG" \
      --query-execution-context Database=airline_sentiment \
      --query-string "$sql" --query QueryExecutionId --output text)"
  while true; do
    local st; st="$(aws athena get-query-execution --query-execution-id "$qid" \
        --query QueryExecution.Status.State --output text)"
    [[ "$st" == "SUCCEEDED" ]] && break
    [[ "$st" == "FAILED" || "$st" == "CANCELLED" ]] && { echo "Athena $st: $1"; exit 1; }
    sleep 2
  done
  aws athena get-query-execution --query-execution-id "$qid" \
    --query "QueryExecution.Statistics.[DataScannedInBytes,EngineExecutionTimeInMillis]" --output text \
    | awk -v f="$(basename "$1")" '{printf "    %-34s scanned=%s bytes  engine=%s ms\n", f, $1, $2}'
}

echo "==> Creating Athena tables"
for f in "$ROOT"/sql/athena/0*.sql; do athena "$f"; done

echo "==> Running analysis queries"
for f in "$ROOT"/sql/athena/analysis/*.sql; do athena "$f"; done

echo "Done. Connect QuickSight to Athena workgroup '$WG' (see docs/quicksight.md)."
