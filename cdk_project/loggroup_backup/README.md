# LogGroup Backup to S3 — AWS Batch (Fargate Spot)

Automated solution to back up AWS CloudWatch Log Groups to S3 with **Intelligent-Tiering** storage class using **AWS Batch with Fargate Spot** for cost-effective, timeout-free execution.

---

## Architecture Overview

```
┌──────────────┐     ┌──────────────────┐     ┌───────────────────────────────────────┐
│  EventBridge │────▶│  AWS Batch        │────▶│  Docker Container (Fargate Spot)      │
│  (Scheduled) │     │  Job Submission   │     │                                       │
└──────────────┘     └──────────────────┘     │  1. Check DynamoDB for status          │
                            │                  │  2. Create IN_PROGRESS entry           │
                     ┌──────▼──────┐          │  3. Increase retention temporarily     │
                     │ Job Queue   │          │     (only if short finite retention)   │
                     │ (Priority)  │          │  4. Export to S3 (configurable retries)│
                     └──────┬──────┘          │  5. Validate S3 files                  │
                            │                  │  6. Update DynamoDB (pass/fail)        │
                     ┌──────▼──────────┐      └───────────────────────────────────────┘
                     │ Compute Env     │                │               │
                     │ (Fargate Spot)  │           ✅ Success       ❌ Failure
                     │ ~70% savings    │                │               │
                     └─────────────────┘         Reset retention   Keep retention
                                                 DynamoDB ──▶      DynamoDB ──▶
                                                  COMPLETED          FAILED
                                                                       │
                                                                  SNS + Alarm
```

### Flow

1. **EventBridge** submits a Batch job on a configurable schedule (default: daily at 2:00 AM UTC).
2. **AWS Batch** launches a **Fargate Spot** container from the Docker image stored in ECR.
3. The **Python script** discovers all CloudWatch Log Groups (optionally filtered by prefix).
4. **For each Log Group:**
   - Checks **DynamoDB** — if already `COMPLETED` for today, skip.
   - Creates a DynamoDB entry with `IN_PROGRESS` status and timestamp.
   - **Increases retention period** temporarily — **only** for log groups with short finite retention (e.g., 3 days). Log groups with `Never Expire` are **not touched**.
   - Calls `CreateExportTask` to export logs to **S3** (configurable retry attempts).
   - **Validates** that files were successfully written to S3.
5. **On Success:** Resets the original retention period (if changed), updates DynamoDB to `COMPLETED`.
6. **On Failure** (after retries exhausted): Keeps the increased retention (if changed), updates DynamoDB to `FAILED`, sends **SNS notification(s)**, and triggers a **CloudWatch Alarm**.
7. **Exit Code:** The script exits with code `1` if ANY log group failed, causing Batch to mark the job as `FAILED`.

### Why Batch Instead of Lambda?

| Feature | Lambda | Batch (Fargate Spot) |
|---------|--------|---------------------|
| **Max Runtime** | 15 minutes | Unlimited (configurable, default 2 hours) |
| **Cost** | Pay per invocation + duration | ~70% cheaper with Spot pricing |
| **Memory** | Up to 10 GB | Up to 30 GB |
| **vCPU** | Up to 6 | Up to 16 |
| **Resume Logic** | Required (timeout mid-run) | Not needed (completes in one run) |
| **Docker Support** | Layers only | Full Docker container |

---

## Module Structure

```
loggroup_backup/
├── README.md                                    # ← You are here
├── __init__.py
├── log_group_backup_stack.py                    # CDK Stack definition
├── config/
│   ├── loggroupbackup_config_dev.json           # Primary region settings
│   └── loggroupbackup_alternative_config_dev.json # Alternative region settings
└── batch_code/                                  # Docker container source
    ├── Dockerfile                               # python:3.12-slim + boto3
    ├── requirements.txt                         # Python dependencies
    └── loggroup_backup_handler.py               # Backup script (standalone)
```

---

## AWS Resources Provisioned (Per Region)

| Resource | Service | Purpose |
|----------|---------|---------| 
| Backup Bucket | S3 | Stores exported log data with Intelligent-Tiering lifecycle |
| Export Tracker | DynamoDB | Tracks export status per log group per day |
| Notification Topic | SNS | Sends failure alerts via email (supports multiple recipients) |
| Image Repository | ECR | Named repository with lifecycle rules for the backup Docker image |
| Compute Environment | AWS Batch (Fargate Spot) | Serverless Spot compute for running the backup container |
| Job Queue | AWS Batch | Queues and schedules job submissions |
| Job Definition | AWS Batch | Container config, IAM roles, environment variables, resource limits |
| Batch Job Role | IAM | Grants container permissions for Logs, S3, DynamoDB, SNS |
| Batch Execution Role | IAM | Grants ECS/Fargate permission to pull image from ECR, write logs |
| EventBridge Batch Role | IAM | Grants EventBridge permission to submit Batch jobs |
| Backup Schedule | EventBridge | Triggers Batch job on a cron schedule |
| Batch Job Log Group | CloudWatch Logs | Stores container stdout/stderr logs |
| Error Alarm | CloudWatch | Fires alarm on Batch job failures → SNS |

---

## Configuration

All settings are read from `config/loggroupbackup_config_{env}.json` (primary) and `config/loggroupbackup_alternative_config_{env}.json` (alternative region).

### Config Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| **Schedule** | | | |
| `schedule_expression` | String | `cron(0 2 * * ? *)` | EventBridge cron/rate expression |
| **VPC** | | | |
| `vpc_id` | String | — | **Required.** VPC ID for Fargate Spot compute |
| **S3** | | | |
| `s3_bucket_name` | String | — | **Required.** Target S3 bucket (must be globally unique) |
| `s3_versioned` | Boolean | `true` | Enable S3 versioning |
| `s3_encryption` | String | `S3_MANAGED` | `S3_MANAGED` / `KMS_MANAGED` / `KMS` / `UNENCRYPTED` |
| **DynamoDB** | | | |
| `dynamodb_table_name` | String | `LogGroupExportTracker` | Tracking table name |
| `dynamodb_billing_mode` | String | `PAY_PER_REQUEST` | `PAY_PER_REQUEST` / `PROVISIONED` |
| `dynamodb_point_in_time_recovery` | Boolean | `true` | Enable PITR |
| **SNS** | | | |
| `sns_emails` | String | — | Comma-separated email addresses |
| `sns_topic_display_name` | String | — | SNS topic display name |
| **ECR** | | | |
| `ecr_repository_name` | String | `loggroup-backup-batch` | ECR repository name |
| `ecr_image_tag` | String | `latest` | Docker image tag to use |
| `ecr_scan_on_push` | Boolean | `true` | Enable vulnerability scanning on push |
| `ecr_max_image_count` | Number | `5` | Max images to keep (lifecycle rule) |
| `ecr_removal_on_delete` | String | `RETAIN` | `RETAIN` / `DESTROY` on stack deletion |
| **Batch** | | | |
| `batch_job_definition_name` | String | `loggroup-backup-job` | Job definition name |
| `batch_vcpus` | Number | `1` | vCPUs per job |
| `batch_memory_mib` | Number | `2048` | Memory in MiB per job |
| `batch_timeout_minutes` | Number | `120` | Job timeout (no Lambda 15-min limit!) |
| `batch_compute_env_name` | String | `loggroup-backup-compute` | Compute environment name |
| `batch_job_queue_name` | String | `loggroup-backup-queue` | Job queue name |
| `batch_max_vcpus` | Number | `4` | Max vCPUs for compute environment |
| `batch_assign_public_ip` | Boolean | `true` | Assign public IP (for public subnet) |
| `batch_job_description` | String | — | Job description |
| `batch_use_spot` | Boolean | `true` | Use Fargate Spot (`true`) or On-Demand (`false`) |
| **CloudWatch Alarm** | | | |
| `alarm_evaluation_periods` | Number | `1` | Evaluation periods |
| `alarm_threshold` | Number | `1` | Failure count threshold |
| `alarm_period_minutes` | Number | `5` | Metric period |
| `alarm_description` | String | — | Alarm description |
| **Export** | | | |
| `export_prefix` | String | `loggroup-exports` | S3 key prefix |
| `temp_retention_days` | Number | `30` | Temporary retention for short-retention log groups |
| `log_group_prefixes` | Array | `[]` | Filter by prefix (empty = all) |
| `full_export_mode` | Boolean | `false` | `true` = export ALL data from creation; `false` = last N days |
| `export_days_back` | Number | `1` | Days of logs per export (ignored in full export mode) |
| `max_retries` | Number | `3` | Max retry attempts |
| `export_poll_interval_seconds` | Number | `10` | Poll interval |
| `export_timeout_seconds` | Number | `300` | Per-export timeout |

---

## Export Modes

| Mode | Config | Behavior |
|------|--------|----------|
| **Incremental** (default) | `"full_export_mode": false` | Exports only the last `export_days_back` days of data per run |
| **Full Export** | `"full_export_mode": true` | Exports ALL data from each log group's creation date to now |

> **First-time setup:** Set `full_export_mode: true` on first deploy to back up all historical data. After the initial run completes, set it back to `false` for daily incremental backups.

---

## Retention Handling

| Log Group Retention | What Happens |
|--------------------|-------------|
| **Never Expire** | No change. Export runs normally. |
| **≥ temp_retention_days** (e.g., 90 days) | No change needed. Already safe. |
| **< temp_retention_days** (e.g., 3 days) | Temporarily increased → export → reset on success |

`temp_retention_days` is a **safety net** only for log groups with short finite retention to prevent data deletion during the export window.

---

## Prerequisites

- **Docker** (for building and pushing the container image to ECR)
- **Existing VPC** with public subnets (VPC ID goes in config)

---

## Deployment

### 1. Configure

Update the config files with your values:

```bash
# Primary region settings (SET YOUR VPC ID!)
vi config/loggroupbackup_config_dev.json

# Alternative region settings (if needed)
vi config/loggroupbackup_alternative_config_dev.json
```

> ⚠️ **Critical:** Replace `vpc-xxxxxxxxxxxxxxxxx` with your actual VPC ID.

### 2. Deploy Infrastructure

From the project root:

```bash
export DEPLOY_ENV=dev
cdk deploy --all    # Creates ECR repo, Batch infra, S3, DynamoDB, SNS, EventBridge
```

### 3. Build & Push Docker Image to ECR

After the stack is deployed, build and push the Docker image:

```bash
# Set variables (use the ECR URI from cdk deploy output)
AWS_ACCOUNT_ID="123456789"
AWS_REGION="ca-central-1"
ECR_REPO_NAME="loggroup-backup-batch"   # Must match ecr_repository_name in config
IMAGE_TAG="latest"                       # Must match ecr_image_tag in config

# Authenticate Docker with ECR
aws ecr get-login-password --region ${AWS_REGION} | \
  docker login --username AWS --password-stdin ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com

# Build the Docker image
docker build -t ${ECR_REPO_NAME}:${IMAGE_TAG} batch_code/

# Tag for ECR
docker tag ${ECR_REPO_NAME}:${IMAGE_TAG} \
  ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${ECR_REPO_NAME}:${IMAGE_TAG}

# Push to ECR
docker push ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${ECR_REPO_NAME}:${IMAGE_TAG}
```

> 💡 **CI/CD Tip:** The above commands can be integrated into a CodePipeline, GitHub Actions, or any CI/CD pipeline for automated image builds on code changes.

### 4. Post-Deployment

1. **Confirm SNS subscription** — Check email(s) for confirmation links from AWS.
2. **Test manually** — Submit a Batch job from the AWS Console to verify the first export.
3. **Monitor** — Check CloudWatch Logs (`/aws/batch/loggroup-backup-job`) for job output.

---

## Initial Historical Backup

For first-time setup with existing log groups containing months of data:

```bash
# Step 1: Enable full export mode in config
# Set "full_export_mode": true in loggroupbackup_config_dev.json

# Step 2: Deploy and run
export DEPLOY_ENV=dev
cdk deploy --all

# Step 3: Submit Batch job manually (or wait for schedule)
# The job will export ALL data from each log group's creation date
# No timeout limit — it runs until complete!

# Step 4: After all log groups show COMPLETED in DynamoDB,
# set "full_export_mode": false and redeploy for daily incremental backups
cdk deploy --all
```

---

## S3 Export Structure

```
s3://<bucket>/<export_prefix>/<export_date>/<sanitized_log_group_name>/<task_id>/
    ├── 000000.gz
    ├── 000001.gz
    └── ...
```

Example:
```
s3://loggroup-backup-123456789-ca-central-1/
└── loggroup-exports/
    └── 2026-04-16/
        ├── aws-lambda-my-function/
        │   └── <task-id>/
        │       ├── 000000.gz
        │       └── 000001.gz
        └── ecs-my-service-web/
            └── <task-id>/
                └── 000000.gz
```

Log group name sanitization: `/aws/lambda/my-function` → `aws-lambda-my-function`

---

## Manual Job Submission

To trigger a backup outside the schedule:

```bash
aws batch submit-job \
  --job-name "loggroup-backup-manual" \
  --job-queue "loggroup-backup-queue" \
  --job-definition "loggroup-backup-job"
```

---

## IAM Permissions

### Batch Job Role (what the script can do)

```
logs:DescribeLogGroups       — Discover all log groups
logs:CreateExportTask        — Start export to S3
logs:DescribeExportTasks     — Poll export status
logs:PutRetentionPolicy      — Temporarily increase retention
logs:DeleteRetentionPolicy   — Reset retention to Never Expire
dynamodb:GetItem/PutItem     — Read/write export tracking table
s3:GetObject/PutObject/List  — Validate exported files
sns:Publish                  — Send failure notifications
```

### Batch Execution Role (what Fargate needs)

```
ecr:GetAuthorizationToken    — Authenticate with ECR
ecr:BatchGetImage            — Pull Docker image layers
logs:CreateLogStream         — Write container logs to CloudWatch
logs:PutLogEvents            — Write container logs to CloudWatch
```

---

## Important Notes

> ⚠️ **AWS Export Limit**: `CreateExportTask` allows only **one concurrent export per account**. The script processes log groups sequentially and handles `LimitExceededException` by waiting and retrying.

> ⚠️ **Docker Image Required**: You must build and push the Docker image to ECR **before** the first Batch job runs. See the "Build & Push Docker Image" section above.

> ⚠️ **Image Updates**: When you modify `batch_code/loggroup_backup_handler.py`, you must rebuild and push the Docker image to ECR. The CDK stack does **not** automatically rebuild the image.

> ⚠️ **VPC Required**: You must provide a valid VPC ID in the config file. The VPC must have public subnets if `batch_assign_public_ip` is `true`.

> ⚠️ **Spot Interruptions**: Fargate Spot tasks can be interrupted with 2-minute warning. If interrupted, the Batch job is retried automatically. DynamoDB tracking ensures already-completed log groups are not re-exported.

> ⚠️ **Full Export Mode**: With many log groups and months of data, a full export may take hours. Unlike Lambda, Batch has no 15-minute timeout — the job runs until complete or until `batch_timeout_minutes` is reached.

> 💡 **Idempotent**: DynamoDB tracking ensures completed log groups are never re-exported. Failed and in-progress ones are automatically retried on the next run.

> 💡 **Retention Safety**: `temp_retention_days` only affects log groups with short finite retention (e.g., 3 days). Log groups with `Never Expire` retention are **never modified**.

> 💡 **Cost Savings**: Fargate Spot provides ~70% savings compared to On-Demand. Set `batch_use_spot: false` in config to use On-Demand if Spot interruptions are a concern.

---

## Stack Outputs

| Output | Description |
|--------|-------------|
| `BackupBucketName` | S3 bucket name |
| `DynamoDBTableName` | DynamoDB tracking table name |
| `SNSTopicArn` | SNS notification topic ARN |
| `ECRRepositoryUri` | ECR repository URI (for docker push) |
| `ECRRepositoryName` | ECR repository name |
| `BatchJobDefinitionArn` | Batch job definition ARN |
| `BatchJobQueueArn` | Batch job queue ARN |
| `BatchComputeEnvArn` | Batch compute environment ARN |
| `EventBridgeRuleName` | EventBridge schedule rule name |
| `VpcId` | VPC ID used by compute environment |
