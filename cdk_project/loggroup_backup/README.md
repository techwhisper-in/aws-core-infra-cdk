# LogGroup Backup Stack

CDK Stack module that provisions all AWS resources required to automate CloudWatch Log Group exports to S3 with Intelligent-Tiering storage. Fully config-driven — no code changes needed for operational updates.

---

## Module Structure

```
loggroup_backup/
├── README.md                                              # ← You are here
├── __init__.py                                            # Package init
├── log_group_backup_stack.py                              # CDK Stack definition
├── config/
│   ├── loggroupbackup_config_dev.json                     # Primary region settings
│   └── loggroupbackup_alternative_config_dev.json         # Alternative region settings
└── lambda_code/
    └── loggroup_backup_handler.py                         # Lambda function source code
```

---

## Dual-Region Deployment

This stack supports deployment to **two regions** independently:

| Stack Name | Config File | Region Source | Enable Flag |
|------------|-------------|---------------|-------------|
| `{Env}LogGroupBackup` | `loggroupbackup_config_{env}.json` | `environments.primary` | `loggroup_backup` |
| `{Env}LogGroupBackupAlternative` | `loggroupbackup_alternative_config_{env}.json` | `environments.alternative` | `loggroup_backup_alternative` |

Each region gets its own S3 bucket, DynamoDB table, Lambda function, SNS topic, EventBridge rule, and CloudWatch alarm with independently configurable names and settings.

---

## Stack Resources

The `LogGroupBackup` stack (`log_group_backup_stack.py`) provisions:

### 1. S3 Bucket
- **Intelligent-Tiering** lifecycle rule (transition on day 0)
- Encryption type configurable: `S3_MANAGED`, `KMS_MANAGED`, `KMS`, `UNENCRYPTED`
- Versioning configurable (default: enabled)
- Public access blocked
- Bucket policy allowing CloudWatch Logs service to write (`logs.<region>.amazonaws.com`)
- `RemovalPolicy.RETAIN` — not deleted on `cdk destroy`

### 2. DynamoDB Table
- **Partition Key**: `log_group_name` (String)
- **Sort Key**: `export_date` (String)
- Billing mode configurable: `PAY_PER_REQUEST` / `PROVISIONED`
- Point-in-time recovery configurable (default: enabled)
- `RemovalPolicy.RETAIN`

#### DynamoDB Item Schema

| Attribute | Type | Description |
|-----------|------|-------------|
| `log_group_name` | String (PK) | Full log group name (e.g., `/aws/lambda/my-func`) |
| `export_date` | String (SK) | Export date in `YYYY-MM-DD` format |
| `status` | String | `IN_PROGRESS` / `COMPLETED` / `FAILED` |
| `in_progress_timestamp` | String | ISO timestamp when export started |
| `completion_timestamp` | String | ISO timestamp when export completed |
| `original_retention_days` | Number/String | Original retention (or `NEVER_EXPIRE`) |
| `error_details` | String | Error message on failure |
| `updated_at` | String | Last update ISO timestamp |

### 3. SNS Topic
- Display name configurable via `sns_topic_display_name`
- Supports **multiple email subscriptions** (comma-separated in `sns_emails`)
- Example: `"sns_emails": "admin@example.com,devops@example.com,oncall@example.com"`

### 4. Lambda Function
- All properties configurable via JSON config:
  - **Runtime**: `PYTHON_3_8` through `PYTHON_3_13`
  - **Memory**: any valid Lambda memory value
  - **Timeout**: up to 15 minutes
  - **Function name**, **handler path**, **description**
- See [Lambda Function Details](#lambda-function-details) below

### 5. EventBridge Rule
- Schedule expression and description configurable
- Targets the Lambda function

### 6. CloudWatch Alarm
- Monitors Lambda error metric
- Evaluation periods, threshold, metric period, and description all configurable
- Alarm action: Publishes to SNS topic

### 7. IAM Role
Permissions granted to the Lambda function:

| Permission | Resource | Purpose |
|------------|----------|---------|
| `logs:DescribeLogGroups` | `*` | List all log groups |
| `logs:CreateExportTask` | `*` | Create S3 export tasks |
| `logs:DescribeExportTasks` | `*` | Poll export task status |
| `logs:PutRetentionPolicy` | `*` | Increase retention temporarily |
| `logs:DeleteRetentionPolicy` | `*` | Reset to "Never Expire" |
| DynamoDB read/write | Tracking table | Status tracking |
| S3 read/write | Backup bucket | Validation |
| SNS publish | Notification topic | Failure alerts |

---

## Lambda Function Details

### `loggroup_backup_handler.py`

The Lambda function implements the following flow for **each log group**:

```
┌─────────────────────────────────┐
│  Check DynamoDB for status      │
│  (PK: log_group, SK: date)      │
└────────────┬────────────────────┘
             │
     ┌───────┴───────┐
     │   COMPLETED?  │
     └───────┬───────┘
        Yes  │  No
        ↓    ↓
     Skip   ┌──────────────────────────────┐
             │ 1. DynamoDB → IN_PROGRESS    │
             │ 2. Increase retention        │
             │    (only if short finite)    │
             │ 3. Export to S3 (N retries)  │
             │    a. CreateExportTask       │
             │    b. Poll until complete    │
             │    c. Validate S3 objects    │
             └──────────┬─────────────────┘
                        │
               ┌────────┴────────┐
               │    Success?     │
               └────────┬────────┘
                  Yes   │   No
                  ↓     ↓
           ┌──────────┐ ┌──────────────────┐
           │ Reset    │ │ Keep retention   │
           │ retention│ │ DynamoDB → FAILED│
           │ DynamoDB │ │ SNS notification │
           │ →COMPLETE│ │ Log error details│
           └──────────┘ └──────────────────┘
```

### Export Modes

| Mode | `full_export_mode` | Start Time | Use Case |
|------|--------------------|------------|----------|
| **Incremental** | `false` | `now - export_days_back` | Daily scheduled backups |
| **Full Export** | `true` | Log group `creationTime` | Initial historical backup, one-time full dump |

In **Full Export Mode**, the Lambda reads each log group's `creationTime` from the `describe_log_groups` API response and uses it as the export start time. This exports **all data ever written** to the log group.

### Retention Handling

| Log Group Retention | Action | Reset on Success | Reset on Failure |
|---------------------|--------|-----------------|-----------------|
| **Never Expire** (None) | No change | N/A | N/A |
| **≥ temp_retention_days** | No change | N/A | N/A |
| **< temp_retention_days** | Increase to temp | Reset to original | Kept at temp (safety) |

The `temp_retention_days` config is a **safety net** only for log groups with short finite retention to prevent data deletion during the export window.

### Key Behaviors

| Behavior | Detail |
|----------|--------|
| **Graceful timeout** | Checks `context.get_remaining_time_in_millis()` before each log group. Stops if < 2 min remain. |
| **Idempotent** | Skips `COMPLETED` entries. Re-processes `IN_PROGRESS` and `FAILED` on next run. |
| **Sequential exports** | AWS limits one active `CreateExportTask` per account. Processes one at a time. |
| **LimitExceededException** | If another export is running, waits 60s and retries. |
| **Retry backoff** | 5s × attempt number between retries (5s, 10s, 15s). |
| **Never Expire safe** | Retention is never touched for log groups with Never Expire. |

### Environment Variables

All set automatically by the CDK stack from config values:

| Variable | Source Config Key |
|----------|-------------------|
| `S3_BUCKET_NAME` | `s3_bucket_name` |
| `DYNAMODB_TABLE_NAME` | `dynamodb_table_name` |
| `SNS_TOPIC_ARN` | Auto-generated from SNS topic |
| `EXPORT_PREFIX` | `export_prefix` |
| `TEMP_RETENTION_DAYS` | `temp_retention_days` |
| `LOG_GROUP_PREFIXES` | `log_group_prefixes` (JSON array) |
| `FULL_EXPORT_MODE` | `full_export_mode` |
| `EXPORT_DAYS_BACK` | `export_days_back` |
| `MAX_RETRIES` | `max_retries` |
| `EXPORT_POLL_INTERVAL_SECONDS` | `export_poll_interval_seconds` |
| `EXPORT_TIMEOUT_SECONDS` | `export_timeout_seconds` |

---

## Configuration Reference

### Config File Locations

```
loggroup_backup/config/
├── loggroupbackup_config_dev.json                     # Primary region (ca-central-1)
└── loggroupbackup_alternative_config_dev.json         # Alternative region (us-east-1)
```

### Full Parameter List

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `schedule_expression` | String | `cron(0 2 * * ? *)` | EventBridge cron/rate expression |
| `s3_bucket_name` | String | — | Globally unique S3 bucket name |
| `s3_versioned` | Boolean | `true` | Enable versioning |
| `s3_encryption` | String | `S3_MANAGED` | Encryption type |
| `dynamodb_table_name` | String | `LogGroupExportTracker` | DynamoDB table name |
| `dynamodb_billing_mode` | String | `PAY_PER_REQUEST` | Billing mode |
| `dynamodb_point_in_time_recovery` | Boolean | `true` | Enable PITR |
| `sns_emails` | String | — | Comma-separated emails |
| `sns_topic_display_name` | String | — | Topic display name |
| `lambda_function_name` | String | `loggroup-backup-handler` | Function name |
| `lambda_runtime` | String | `PYTHON_3_12` | Runtime version |
| `lambda_memory_size` | Number | `256` | Memory in MB |
| `lambda_timeout_minutes` | Number | `15` | Timeout in minutes |
| `lambda_handler` | String | `loggroup_backup_handler.lambda_handler` | Handler path |
| `lambda_description` | String | — | Function description |
| `eventbridge_rule_description` | String | — | Rule description |
| `alarm_evaluation_periods` | Number | `1` | Alarm eval periods |
| `alarm_threshold` | Number | `1` | Error threshold |
| `alarm_period_minutes` | Number | `5` | Metric period |
| `alarm_description` | String | — | Alarm description |
| `export_prefix` | String | `loggroup-exports` | S3 key prefix |
| `temp_retention_days` | Number | `30` | Temporary retention (safety net for short-retention log groups) |
| `log_group_prefixes` | Array | `[]` | Filter prefixes (empty = all) |
| `full_export_mode` | Boolean | `false` | `true` = export from creation; `false` = last N days |
| `export_days_back` | Number | `1` | Days per export (ignored in full export mode) |
| `max_retries` | Number | `3` | Max retry attempts |
| `export_poll_interval_seconds` | Number | `10` | Poll interval |
| `export_timeout_seconds` | Number | `300` | Per-export timeout |

### Adding a New Environment

Create environment-specific config files:

```bash
# Environment config
cp cdk_project/config/environment_config_dev.json \
   cdk_project/config/environment_config_prod.json

# Primary stack config
cp cdk_project/loggroup_backup/config/loggroupbackup_config_dev.json \
   cdk_project/loggroup_backup/config/loggroupbackup_config_prod.json

# Alternative stack config
cp cdk_project/loggroup_backup/config/loggroupbackup_alternative_config_dev.json \
   cdk_project/loggroup_backup/config/loggroupbackup_alternative_config_prod.json
```

Update the values for production (account ID, bucket names, email addresses, etc.) and deploy:

```bash
export DEPLOY_ENV=prod && cdk deploy --all
```

---

## S3 Export Structure

```
s3://<bucket>/<export_prefix>/<export_date>/<sanitized_log_group_name>/<task_id>/
    ├── 000000.gz
    ├── 000001.gz
    └── ...
```

- **File format**: gzip compressed plain text
- **Naming**: AWS auto-numbers: `000000.gz`, `000001.gz`, etc.
- **Splitting**: Large log streams split into ~750 MB files
- **Storage class**: Initially STANDARD, transitions to Intelligent-Tiering via lifecycle rule
- **Name sanitization**: `/aws/lambda/my-function` → `aws-lambda-my-function`

---

## Troubleshooting

| Issue | Cause | Resolution |
|-------|-------|------------|
| Export stuck in `IN_PROGRESS` | Lambda timed out mid-export | Next scheduled run will re-attempt |
| `LimitExceededException` | Another export task running | Lambda waits 60s and retries automatically |
| No files in S3 after export | Log group had no data in time range | Check `export_days_back` or enable `full_export_mode` |
| SNS email not received | Subscription not confirmed | Check email for AWS confirmation link |
| DynamoDB shows `FAILED` | Export failed after all retries | Check Lambda CloudWatch Logs for error details |
| Stack deploy fails | S3 bucket name already taken | Change `s3_bucket_name` to a globally unique name |
| Full export takes many runs | Many log groups with large data | Expected behavior — tracks progress in DynamoDB, resumes automatically |
