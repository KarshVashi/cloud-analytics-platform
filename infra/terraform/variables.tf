variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
  default     = "cloud-analytics-platform"
}

variable "environment" {
  description = "Environment name (e.g., dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "bucket_name" {
  description = "S3 bucket name (optional - if not provided, will be auto-generated)"
  type        = string
  default     = ""
}

variable "prefix" {
  description = "S3 object prefix for all data"
  type        = string
  default     = "cap"
}

variable "enable_lifecycle_rules" {
  description = "Enable lifecycle rules for cost optimization"
  type        = bool
  default     = false
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}

variable "github_org" {
  description = "GitHub organisation or username that owns the repository"
  type        = string
  default     = "KarshVashi"
}

variable "github_repo" {
  description = "GitHub repository name"
  type        = string
  default     = "cloud-analytics-platform"
}
