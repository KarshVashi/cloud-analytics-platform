# Generate unique bucket name if not provided
resource "random_id" "bucket_suffix" {
  byte_length = 4
}

locals {
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_name}-${var.environment}-${random_id.bucket_suffix.hex}"

  common_tags = merge(
    {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "Terraform"
    },
    var.tags
  )
}

# S3 bucket for analytics data
resource "aws_s3_bucket" "analytics_data" {
  bucket = local.bucket_name

  tags = merge(
    local.common_tags,
    {
      Name = "${var.project_name}-analytics-data"
    }
  )
}

# Enable versioning
resource "aws_s3_bucket_versioning" "analytics_data" {
  bucket = aws_s3_bucket.analytics_data.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Enable server-side encryption
resource "aws_s3_bucket_server_side_encryption_configuration" "analytics_data" {
  bucket = aws_s3_bucket.analytics_data.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Block public access
resource "aws_s3_bucket_public_access_block" "analytics_data" {
  bucket = aws_s3_bucket.analytics_data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Optional lifecycle rules for cost optimization
resource "aws_s3_bucket_lifecycle_configuration" "analytics_data" {
  count  = var.enable_lifecycle_rules ? 1 : 0
  bucket = aws_s3_bucket.analytics_data.id

  # Transition old raw_landing data to cheaper storage
  rule {
    id     = "raw-landing-transition"
    status = "Enabled"

    filter {
      prefix = "${var.prefix}/raw_landing/"
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 180
      storage_class = "GLACIER_IR"
    }
  }

  # Transition old quarantine data to cheaper storage
  rule {
    id     = "quarantine-transition"
    status = "Enabled"

    filter {
      prefix = "${var.prefix}/quarantine/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
  }

  # Delete old observability artifacts after 1 year
  rule {
    id     = "observability-expiration"
    status = "Enabled"

    filter {
      prefix = "${var.prefix}/observability/"
    }

    expiration {
      days = 365
    }
  }
}
