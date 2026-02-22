output "workgroup_endpoint" {
  description = "Hostname of the Redshift Serverless workgroup (use as REDSHIFT_HOST)"
  value       = aws_redshiftserverless_workgroup.main.endpoint[0].address
}

output "port" {
  description = "Redshift port"
  value       = 5439
}

output "database_name" {
  description = "Default database name"
  value       = var.database_name
}

output "namespace_name" {
  description = "Redshift Serverless namespace name"
  value       = aws_redshiftserverless_namespace.main.namespace_name
}

output "workgroup_name" {
  description = "Redshift Serverless workgroup name"
  value       = aws_redshiftserverless_workgroup.main.workgroup_name
}

output "redshift_s3_role_arn" {
  description = "IAM role ARN that Redshift uses to access S3"
  value       = aws_iam_role.redshift_s3.arn
}
