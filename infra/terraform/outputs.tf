output "bucket_name" {
  description = "Name of the S3 bucket for analytics data"
  value       = aws_s3_bucket.analytics_data.bucket
}

output "bucket_arn" {
  description = "ARN of the S3 bucket"
  value       = aws_s3_bucket.analytics_data.arn
}

output "prefix" {
  description = "S3 object prefix for all data"
  value       = var.prefix
}

output "bucket_region" {
  description = "Region where the bucket is created"
  value       = aws_s3_bucket.analytics_data.region
}

output "github_actions_role_arn" {
  description = "IAM role ARN for GitHub Actions to assume via OIDC"
  value       = aws_iam_role.github_actions_ci.arn
}

output "cli_examples" {
  description = "Example CLI commands for using the bucket"
  value       = <<-EOT

  # Export for pipeline scripts
  export S3_BUCKET=${aws_s3_bucket.analytics_data.bucket}
  export S3_PREFIX=${var.prefix}

  # Ingestion example
  python ingestion/src/ingest_raw_to_landing.py \
    --target s3 \
    --s3-bucket ${aws_s3_bucket.analytics_data.bucket} \
    --s3-prefix ${var.prefix} \
    --run-date 2026-02-01 \
    --overwrite

  # List objects
  aws s3 ls s3://${aws_s3_bucket.analytics_data.bucket}/${var.prefix}/ --recursive

  EOT
}
