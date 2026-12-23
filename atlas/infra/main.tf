# iati.rorads.com: "Where the trail goes cold". Static site (../site) on S3 + CloudFront, plus one small Lambda
# (../api) for search and tracing. The Lambda carries its own read-only SQLite file, so there is no database to run,
# nothing to wake up, and nothing that costs money while idle.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }

  # Same state bucket as pa-general-purpose/projects/cloud-ops.
  backend "s3" {
    bucket       = "pa-cloud-ops-tfstate-249085384162"
    key          = "iati-trail-atlas/prod/terraform.tfstate"
    region       = "eu-west-2"
    profile      = "personal-admin-tf"
    use_lockfile = true
    encrypt      = true
  }
}

locals {
  domain   = "rorads.com"
  hostname = "iati.rorads.com"
  bucket   = "iati-trail-atlas-prod-249085384162"
  tags = {
    project     = "iati-trail-atlas"
    environment = "prod"
    managed_by  = "iati-graph-from-pg/atlas/infra"
  }
}

provider "aws" {
  region  = "eu-west-2"
  profile = "personal-admin-tf"
  default_tags { tags = local.tags }
}

# ACM certificates for CloudFront must live in us-east-1.
provider "aws" {
  alias   = "us_east_1"
  region  = "us-east-1"
  profile = "personal-admin-tf"
  default_tags { tags = local.tags }
}

data "aws_route53_zone" "root" {
  name = local.domain
}

# --- Storage ---------------------------------------------------------------

resource "aws_s3_bucket" "site" {
  bucket = local.bucket
}

resource "aws_s3_bucket_public_access_block" "site" {
  bucket                  = aws_s3_bucket.site.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "site" {
  bucket = aws_s3_bucket.site.id
  rule { object_ownership = "BucketOwnerEnforced" }
}

# No versioning: everything in the bucket is rebuilt from git by deploy.sh.

resource "aws_cloudfront_origin_access_control" "site" {
  name                              = "iati-trail-atlas-prod"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

data "aws_iam_policy_document" "site" {
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.site.arn}/*"]
    principals {
      type        = "Service"
      identifiers = ["cloudfront.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "AWS:SourceArn"
      values   = [aws_cloudfront_distribution.site.arn]
    }
  }
}

resource "aws_s3_bucket_policy" "site" {
  bucket     = aws_s3_bucket.site.id
  policy     = data.aws_iam_policy_document.site.json
  depends_on = [aws_s3_bucket_public_access_block.site]
}

# --- Certificate -------------------------------------------------------------

resource "aws_acm_certificate" "site" {
  provider          = aws.us_east_1
  domain_name       = local.hostname
  validation_method = "DNS"
  lifecycle { create_before_destroy = true }
}

resource "aws_route53_record" "cert_validation" {
  for_each = {
    for o in aws_acm_certificate.site.domain_validation_options : o.domain_name => o
  }
  zone_id         = data.aws_route53_zone.root.zone_id
  name            = each.value.resource_record_name
  type            = each.value.resource_record_type
  records         = [each.value.resource_record_value]
  ttl             = 300
  allow_overwrite = true
}

resource "aws_acm_certificate_validation" "site" {
  provider                = aws.us_east_1
  certificate_arn         = aws_acm_certificate.site.arn
  validation_record_fqdns = [for r in aws_route53_record.cert_validation : r.fqdn]
}

# --- Trace API -----------------------------------------------------------------
# Build ../api/build/trace.zip first: infra/build-api.sh

variable "api_concurrency" {
  description = "Copies of the Lambda reserved, and the most that may run at once. -1 for none: this account is limited to 10 in total, which already caps the cost of a spike and leaves nothing to reserve."
  type        = number
  default     = -1
}

resource "aws_iam_role" "api" {
  name = "iati-trail-atlas-api"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "lambda.amazonaws.com" } }]
  })
}

# The function may write its own logs and nothing else.
resource "aws_iam_role_policy" "api_logs" {
  role = aws_iam_role.api.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.api.arn}:*" }]
  })
}

resource "aws_cloudwatch_log_group" "api" {
  name              = "/aws/lambda/iati-trail-atlas-api"
  retention_in_days = 14
}

resource "aws_lambda_function" "api" {
  function_name                  = "iati-trail-atlas-api"
  role                           = aws_iam_role.api.arn
  runtime                        = "python3.13"
  architectures                  = ["arm64"]
  handler                        = "handler.handler"
  filename                       = "${path.module}/../api/build/trace.zip"
  source_code_hash               = filebase64sha256("${path.module}/../api/build/trace.zip")
  memory_size                    = 512
  timeout                        = 10
  reserved_concurrent_executions = var.api_concurrency
  depends_on                     = [aws_cloudwatch_log_group.api]
}

resource "aws_lambda_function_url" "api" {
  function_name      = aws_lambda_function.api.function_name
  authorization_type = "AWS_IAM" # only CloudFront, which signs its requests
}

# Function URLs need both permissions (since October 2025).
resource "aws_lambda_permission" "cloudfront" {
  for_each               = { url = "lambda:InvokeFunctionUrl", invoke = "lambda:InvokeFunction" }
  statement_id           = "cloudfront-${each.key}"
  action                 = each.value
  function_name          = aws_lambda_function.api.function_name
  principal              = "cloudfront.amazonaws.com"
  source_arn             = aws_cloudfront_distribution.site.arn
  function_url_auth_type = each.key == "url" ? "AWS_IAM" : null
}

resource "aws_cloudfront_origin_access_control" "api" {
  name                              = "iati-trail-atlas-api"
  origin_access_control_origin_type = "lambda"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

# Answers only change when the data is rebuilt, so cache them for a day, keyed on the two parameters the API reads.
resource "aws_cloudfront_cache_policy" "api" {
  name        = "iati-trail-atlas-api"
  min_ttl     = 0
  default_ttl = 86400
  max_ttl     = 604800
  parameters_in_cache_key_and_forwarded_to_origin {
    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
    cookies_config { cookie_behavior = "none" }
    headers_config { header_behavior = "none" }
    query_strings_config {
      query_string_behavior = "whitelist"
      query_strings { items = ["q", "id"] }
    }
  }
}

# --- CDN -------------------------------------------------------------------------
# A single page, so default_root_object covers everything and no CloudFront Function is needed.

data "aws_cloudfront_cache_policy" "optimized" {
  name = "Managed-CachingOptimized"
}

data "aws_cloudfront_response_headers_policy" "security" {
  name = "Managed-SecurityHeadersPolicy"
}

resource "aws_cloudfront_distribution" "site" {
  enabled             = true
  is_ipv6_enabled     = true
  http_version        = "http2and3"
  price_class         = "PriceClass_100"
  aliases             = [local.hostname]
  default_root_object = "index.html"
  comment             = "iati.rorads.com (IATI trail atlas)"

  origin {
    origin_id                = "s3"
    domain_name              = aws_s3_bucket.site.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.site.id
  }

  origin {
    origin_id                = "api"
    domain_name              = trimsuffix(trimprefix(aws_lambda_function_url.api.function_url, "https://"), "/")
    origin_access_control_id = aws_cloudfront_origin_access_control.api.id
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
  }

  ordered_cache_behavior {
    path_pattern               = "/api/*"
    target_origin_id           = "api"
    viewer_protocol_policy     = "redirect-to-https"
    allowed_methods            = ["GET", "HEAD"]
    cached_methods             = ["GET", "HEAD"]
    compress                   = true
    cache_policy_id            = aws_cloudfront_cache_policy.api.id
    response_headers_policy_id = data.aws_cloudfront_response_headers_policy.security.id
  }

  default_cache_behavior {
    target_origin_id       = "s3"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    compress               = true
    cache_policy_id        = data.aws_cloudfront_cache_policy.optimized.id
    # HSTS, nosniff, frame-options, referrer-policy.
    response_headers_policy_id = data.aws_cloudfront_response_headers_policy.security.id
  }

  # Without s3:ListBucket a missing key is a 403; report it as a 404.
  custom_error_response {
    error_code            = 403
    response_code         = 404
    response_page_path    = "/index.html"
    error_caching_min_ttl = 10
  }

  restrictions {
    geo_restriction { restriction_type = "none" }
  }

  viewer_certificate {
    acm_certificate_arn      = aws_acm_certificate_validation.site.certificate_arn
    ssl_support_method       = "sni-only"
    minimum_protocol_version = "TLSv1.2_2021"
  }
}

resource "aws_route53_record" "site" {
  for_each = toset(["A", "AAAA"])
  zone_id  = data.aws_route53_zone.root.zone_id
  name     = local.hostname
  type     = each.value
  alias {
    name                   = aws_cloudfront_distribution.site.domain_name
    zone_id                = aws_cloudfront_distribution.site.hosted_zone_id
    evaluate_target_health = false
  }
}

# --- GitHub Actions deploy role (OIDC, no stored keys) -----------------------------
# Lets pushes to main update the site's files (.github/workflows/deploy-atlas.yml). It can't touch the Lambda or any of
# the infrastructure: those still need `terraform apply`. The OIDC provider itself belongs to rorads.github.io/infra/prod.

data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

resource "aws_iam_role" "deploy" {
  name                 = "iati-trail-atlas-deploy"
  description          = "GitHub Actions on rorads/iati-graph-from-pg@main updates the files of iati.rorads.com"
  max_session_duration = 3600
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRoleWithWebIdentity"
      Principal = { Federated = data.aws_iam_openid_connect_provider.github.arn }
      Condition = { StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = "repo:rorads/iati-graph-from-pg:ref:refs/heads/main"
      } }
    }]
  })
}

resource "aws_iam_role_policy" "deploy" {
  name = "deploy-site"
  role = aws_iam_role.deploy.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.site.arn },
      { Effect = "Allow", Action = ["s3:PutObject", "s3:DeleteObject", "s3:GetObject"], Resource = "${aws_s3_bucket.site.arn}/*" },
      { Effect = "Allow", Action = ["cloudfront:CreateInvalidation"], Resource = aws_cloudfront_distribution.site.arn },
    ]
  })
}

# --- Outputs -----------------------------------------------------------------------

output "bucket" { value = aws_s3_bucket.site.id }
output "distribution_id" { value = aws_cloudfront_distribution.site.id }
output "url" { value = "https://${local.hostname}/" }
output "deploy_role" { value = aws_iam_role.deploy.arn }
