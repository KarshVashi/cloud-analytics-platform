# Terraform Infrastructure for Cloud Analytics Platform

This directory contains Terraform configuration to provision AWS infrastructure for the Cloud Analytics Platform.

## Prerequisites

1. **AWS CLI** configured with credentials:
   ```bash
   aws configure
   # OR use AWS_PROFILE environment variable
   export AWS_PROFILE=your-profile-name

   # Verify credentials
   aws sts get-caller-identity
   ```

2. **Terraform** installed (>= 1.0):
   ```bash
   terraform version
   ```

## Resources Provisioned

- **S3 Bucket** for analytics data with:
  - ✅ Versioning enabled
  - ✅ Server-side encryption (AES256)
  - ✅ Public access blocked
  - ✅ Optional lifecycle rules for cost optimization

## Usage

### 1. Initialize Terraform

```bash
cd infra/terraform
terraform init
```

### 2. Plan Infrastructure

Review what will be created:

```bash
terraform plan
```

### 3. Apply Infrastructure

Create the resources:

```bash
terraform apply
```

Type `yes` when prompted.

### 4. View Outputs

After apply completes, you'll see outputs including:
- Bucket name
- Bucket ARN
- Prefix
- Example CLI commands

Save the bucket name for pipeline scripts:

```bash
export S3_BUCKET=$(terraform output -raw bucket_name)
export S3_PREFIX=$(terraform output -raw prefix)
```

### 5. Destroy Infrastructure (when needed)

To tear down all resources:

```bash
terraform destroy
```

**WARNING:** This will delete the S3 bucket and all data. Make sure to backup any important data first.

## Configuration Variables

You can customize the deployment using variables:

### Using command-line

```bash
terraform apply \
  -var="project_name=my-analytics" \
  -var="environment=prod" \
  -var="prefix=analytics-data"
```

### Using terraform.tfvars

Create a `terraform.tfvars` file:

```hcl
project_name  = "my-analytics-platform"
environment   = "production"
bucket_name   = "my-company-analytics-bucket"  # Optional
prefix        = "analytics"
enable_lifecycle_rules = true

tags = {
  Team = "DataEngineering"
  CostCenter = "Analytics"
}
```

Then apply:

```bash
terraform apply
```

## Available Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `project_name` | Project name for resource naming | `cloud-analytics-platform` |
| `environment` | Environment (dev/staging/prod) | `dev` |
| `bucket_name` | S3 bucket name (auto-generated if empty) | `""` |
| `prefix` | S3 object prefix for all data | `cap` |
| `enable_lifecycle_rules` | Enable cost optimization rules | `false` |
| `tags` | Additional resource tags | `{}` |

## S3 Layout

Once provisioned, the bucket will store data with this structure:

```
s3://bucket-name/
└── cap/  (or your configured prefix)
    ├── raw_landing/
    │   ├── customers/
    │   │   └── date=2026-02-01/
    │   │       └── customers.csv
    │   ├── products/
    │   │   └── date=2026-02-01/
    │   │       └── products.csv
    │   └── orders/
    │       └── date=2026-02-01/
    │           └── orders.csv
    ├── silver/
    │   ├── customers/
    │   │   └── date=2026-02-01/
    │   │       └── *.parquet
    │   ├── products/
    │   │   └── date=2026-02-01/
    │   │       └── *.parquet
    │   └── orders/
    │       └── date=2026-02-01/
    │           └── *.parquet
    ├── quarantine/
    │   └── orders/
    │       └── date=2026-02-01/
    │           └── *.parquet
    └── observability/
        └── runs/
            └── run_date=2026-02-01/
                ├── ingestion_manifest.json
                ├── raw_validation_report.json
                ├── silver_metrics.json
                ├── anomaly_report.json
                └── run_summary.json
```

## Lifecycle Rules (Optional)

When `enable_lifecycle_rules = true`, the following policies apply:

**Raw Landing Data:**
- After 90 days → STANDARD_IA (Infrequent Access)
- After 180 days → GLACIER_IR (Instant Retrieval)

**Quarantine Data:**
- After 30 days → STANDARD_IA
- After 90 days → GLACIER_IR

**Observability Artifacts:**
- Deleted after 365 days

This can reduce costs significantly for long-running pipelines.

## Security Best Practices

The Terraform configuration implements AWS security best practices:

1. **Encryption at Rest:** All objects encrypted with AES256
2. **Versioning:** Protects against accidental deletion/modification
3. **Public Access Block:** Prevents accidental public exposure
4. **Least Privilege:** No public bucket policies

### IAM Permissions Required

The AWS user/role running Terraform needs these permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:CreateBucket",
        "s3:DeleteBucket",
        "s3:GetBucketVersioning",
        "s3:PutBucketVersioning",
        "s3:GetEncryptionConfiguration",
        "s3:PutEncryptionConfiguration",
        "s3:GetBucketPublicAccessBlock",
        "s3:PutBucketPublicAccessBlock",
        "s3:GetLifecycleConfiguration",
        "s3:PutLifecycleConfiguration"
      ],
      "Resource": "*"
    }
  ]
}
```

## Troubleshooting

### Bucket Name Already Exists

If you get an error like "bucket name already exists":

1. S3 bucket names are globally unique
2. Either:
   - Set `bucket_name` variable to a unique name
   - Or let Terraform auto-generate one (default behavior)

### State File

Terraform stores state in `terraform.tfstate`.

**For production:**
- Use remote state (S3 + DynamoDB for locking)
- See [Terraform Backend documentation](https://www.terraform.io/docs/language/settings/backends/s3.html)

**For this project:**
- Local state is fine for development

### Credentials Issues

If Terraform can't find AWS credentials:

```bash
# Option 1: Use AWS_PROFILE
export AWS_PROFILE=your-profile

# Option 2: Use environment variables
export AWS_ACCESS_KEY_ID=your-key
export AWS_SECRET_ACCESS_KEY=your-secret
export AWS_DEFAULT_REGION=us-east-1

# Verify
aws sts get-caller-identity
```

## Next Steps

After provisioning infrastructure:

1. Note the bucket name from outputs
2. Update pipeline scripts to use S3 mode:
   ```bash
   # Get outputs
   export S3_BUCKET=$(terraform output -raw bucket_name)
   export S3_PREFIX=$(terraform output -raw prefix)

   # Run pipeline in S3 mode
   cd ../..  # back to project root
   python ingestion/src/ingest_raw_to_landing.py \
     --target s3 \
     --s3-bucket $S3_BUCKET \
     --s3-prefix $S3_PREFIX \
     --run-date 2026-02-01 \
     --overwrite
   ```

3. See main README for complete S3 mode documentation

## Cost Estimates

**Typical costs** (us-east-1):
- S3 storage: ~$0.023/GB/month (Standard)
- S3 storage: ~$0.0125/GB/month (IA, after lifecycle)
- PUT requests: ~$0.005 per 1,000
- GET requests: ~$0.0004 per 1,000

**Example:** 1 GB of data with 100k requests/day
- Storage: ~$0.03/month
- Requests: ~$0.55/month
- **Total: ~$0.58/month**

With lifecycle rules, costs drop by ~50% after aging.

## Support

For issues or questions:
- Check [AWS S3 Documentation](https://docs.aws.amazon.com/s3/)
- Review [Terraform AWS Provider](https://registry.terraform.io/providers/hashicorp/aws/latest/docs)
