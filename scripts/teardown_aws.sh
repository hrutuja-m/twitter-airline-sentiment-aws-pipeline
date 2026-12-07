#!/usr/bin/env bash
# Delete everything deploy_aws.sh created (empties the bucket first).
set -euo pipefail
STACK="${1:-airline-sentiment}"
REGION="${2:-us-east-1}"
export AWS_DEFAULT_REGION="$REGION"

BUCKET="$(aws cloudformation describe-stacks --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)"
echo "==> Emptying s3://$BUCKET"
aws s3 rm "s3://$BUCKET" --recursive
echo "==> Deleting stack $STACK"
aws cloudformation delete-stack --stack-name "$STACK"
aws cloudformation wait stack-delete-complete --stack-name "$STACK"
echo "Deleted."
