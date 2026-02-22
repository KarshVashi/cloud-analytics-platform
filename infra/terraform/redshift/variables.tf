variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "namespace_name" {
  description = "Redshift Serverless namespace name"
  type        = string
  default     = "cap-analytics"
}

variable "workgroup_name" {
  description = "Redshift Serverless workgroup name"
  type        = string
  default     = "cap-analytics-wg"
}

variable "database_name" {
  description = "Default database name created in the namespace"
  type        = string
  default     = "analytics"
}

variable "admin_username" {
  description = "Admin username for the Redshift namespace"
  type        = string
  default     = "admin"
}

variable "admin_password" {
  description = "Admin password for the Redshift namespace (min 8 chars, mixed case, numbers)"
  type        = string
  sensitive   = true
}

variable "s3_bucket_name" {
  description = "Name of the S3 bucket that holds silver data (used for the IAM policy)"
  type        = string
}

variable "tags" {
  description = "Tags applied to all resources"
  type        = map(string)
  default = {
    Project   = "cloud-analytics-platform"
    ManagedBy = "terraform"
  }
}
