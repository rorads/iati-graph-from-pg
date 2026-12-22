#!/usr/bin/env bash
# Upload site/ to iati.rorads.com and clear the cache. The Lambda is deployed by `terraform apply` (after build-api.sh).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); root=$(dirname "$here"); profile=${AWS_PROFILE_WRITE:-personal-admin}
bucket=$(terraform -chdir="$here" output -raw bucket); dist=$(terraform -chdir="$here" output -raw distribution_id)
aws s3 sync "$root/site/" "s3://$bucket/" --delete --exclude '.*' --exclude '*/.*' --exclude index.html --cache-control 'public, max-age=300' --profile "$profile" --only-show-errors
aws s3 cp "$root/site/index.html" "s3://$bucket/index.html" --cache-control 'no-cache' --profile "$profile" --only-show-errors
aws cloudfront create-invalidation --distribution-id "$dist" --paths '/*' --profile "$profile" --query 'Invalidation.Id' --output text
echo "https://iati.rorads.com/"
