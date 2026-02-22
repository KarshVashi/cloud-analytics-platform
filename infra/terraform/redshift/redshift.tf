resource "aws_redshiftserverless_namespace" "main" {
  namespace_name      = var.namespace_name
  db_name             = var.database_name
  admin_username      = var.admin_username
  admin_user_password = var.admin_password
  iam_roles           = [aws_iam_role.redshift_s3.arn]

  tags = var.tags
}

resource "aws_redshiftserverless_workgroup" "main" {
  namespace_name = aws_redshiftserverless_namespace.main.namespace_name
  workgroup_name = var.workgroup_name

  # Minimum RPU capacity — increase for production workloads
  base_capacity = 8

  # Set to true so the workgroup is reachable from outside the VPC.
  # Restrict to a known CIDR in production.
  publicly_accessible = true

  subnet_ids         = data.aws_subnets.default.ids
  security_group_ids = [aws_security_group.redshift.id]

  tags = var.tags
}
