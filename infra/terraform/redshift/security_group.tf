resource "aws_security_group" "redshift" {
  name        = "${var.workgroup_name}-sg"
  description = "Allow Redshift Serverless access on port 5439"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "Redshift port - restrict to your IP in production"
    from_port   = 5439
    to_port     = 5439
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}
