"""
LogGroup Backup Handler — AWS Batch Job

Orchestrates the export of CloudWatch Log Groups to S3 with retry logic
and DynamoDB-based status tracking. Runs as a standalone Python script
inside a Docker container on AWS Batch (Fargate Spot).

Architecture flow (per log group):
  1. Check DynamoDB → if COMPLETED, skip
  2. Create DynamoDB entry (IN_PROGRESS) with timestamp
  3. Increase log group retention period temporarily
  4. Start export to S3 with retry logic (configurable attempts)
     a. Create export task
     b. Wait for completion (poll)
     c. Validate files in S3
  5a. On SUCCESS → reset retention, update DynamoDB to COMPLETED
  5b. On FAILURE → keep retention, update DynamoDB to FAILED, send SNS

Unlike the Lambda version, this script has NO timeout ceiling — it runs
until all log groups are processed (or the Batch job timeout is reached).
"""

import os
import sys
import json
import time
import logging
import boto3
from datetime import datetime, timedelta, timezone
from botocore.exceptions import ClientError

# ---------------------------------------------------------------------------
# Logger — structured logging with timestamps for CloudWatch Logs
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Environment Variables (set by CDK stack via Batch Job Definition)
# ---------------------------------------------------------------------------
S3_BUCKET_NAME = os.environ["S3_BUCKET_NAME"]
DYNAMODB_TABLE_NAME = os.environ["DYNAMODB_TABLE_NAME"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]
EXPORT_PREFIX = os.environ.get("EXPORT_PREFIX", "loggroup-exports")
TEMP_RETENTION_DAYS = int(os.environ.get("TEMP_RETENTION_DAYS", "30"))
LOG_GROUP_PREFIXES = json.loads(os.environ.get("LOG_GROUP_PREFIXES", "[]"))
FULL_EXPORT_MODE = os.environ.get("FULL_EXPORT_MODE", "false").lower() == "true"
EXPORT_DAYS_BACK = int(os.environ.get("EXPORT_DAYS_BACK", "1"))

# ---------------------------------------------------------------------------
# Constants (read from env vars set by CDK stack, config-driven)
# ---------------------------------------------------------------------------
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "3"))
EXPORT_POLL_INTERVAL_SECONDS = int(os.environ.get("EXPORT_POLL_INTERVAL_SECONDS", "10"))
EXPORT_TIMEOUT_SECONDS = int(os.environ.get("EXPORT_TIMEOUT_SECONDS", "300"))

# Valid CloudWatch Logs retention values
VALID_RETENTION_DAYS = [
    1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365,
    400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653,
]

# ---------------------------------------------------------------------------
# Boto3 Clients
# ---------------------------------------------------------------------------
logs_client = boto3.client("logs")
s3_client = boto3.client("s3")
dynamodb_resource = boto3.resource("dynamodb")
sns_client = boto3.client("sns")

tracking_table = dynamodb_resource.Table(DYNAMODB_TABLE_NAME)


# ===========================================================================
# Main Entry Point (replaces lambda_handler)
# ===========================================================================
def main():
    """
    Main entry point — triggered by AWS Batch via EventBridge schedule.

    Iterates over all CloudWatch Log Groups, checks DynamoDB for prior
    completion, and exports any pending log groups to S3 with retry logic.

    Unlike Lambda, there is no timeout ceiling — ALL log groups are
    processed in a single run.

    Exit codes:
      0 — All processed log groups succeeded (or were skipped)
      1 — One or more log groups failed after retries
    """
    logger.info("=== LogGroup Backup Process Started ===")
    logger.info(f"Mode: {'FULL EXPORT' if FULL_EXPORT_MODE else 'INCREMENTAL'} | export_days_back={EXPORT_DAYS_BACK}")

    export_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # End time is always today at midnight UTC
    end_time = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    end_ts = int(end_time.timestamp() * 1000)

    # In incremental mode, calculate a fixed start time
    # In full export mode, start time is per-log-group (based on creationTime)
    if not FULL_EXPORT_MODE:
        start_time = end_time - timedelta(days=EXPORT_DAYS_BACK)
        start_ts = int(start_time.timestamp() * 1000)
        logger.info(
            f"Export date: {export_date} | "
            f"Time range: {start_time.isoformat()} → {end_time.isoformat()}"
        )
    else:
        start_ts = None  # Will be set per log group
        logger.info(
            f"Export date: {export_date} | "
            f"FULL EXPORT: From each log group creation → {end_time.isoformat()}"
        )

    # Discover log groups
    log_groups = get_all_log_groups()
    logger.info(f"Discovered {len(log_groups)} log group(s) to process")

    results = {"processed": 0, "skipped": 0, "success": 0, "failed": 0}

    for lg in log_groups:
        log_group_name = lg["logGroupName"]
        original_retention = lg.get("retentionInDays")  # None = never expire

        logger.info(f"--- Processing: {log_group_name} ---")

        # ----- Check DynamoDB for completed status -----
        status = check_export_status(log_group_name, export_date)

        if status == "COMPLETED":
            logger.info(f"  ✓ Skipping — already COMPLETED for {export_date}")
            results["skipped"] += 1
            continue

        results["processed"] += 1

        # In full export mode, use the log group's creation time as start
        if FULL_EXPORT_MODE:
            creation_time_ms = lg.get("creationTime", 0)
            start_ts = int(creation_time_ms)
            lg_start = datetime.fromtimestamp(creation_time_ms / 1000, tz=timezone.utc)
            logger.info(
                f"  Full export from log group creation: {lg_start.isoformat()} → {end_time.isoformat()}"
            )

        # ----- Step 1: Create DynamoDB entry (IN_PROGRESS) -----
        update_export_status(
            log_group_name,
            export_date,
            "IN_PROGRESS",
            original_retention=original_retention,
        )
        logger.info("  Step 1: DynamoDB entry created (IN_PROGRESS)")

        # ----- Step 2: Increase retention period temporarily -----
        # Only needed for log groups with SHORT finite retention (e.g. 1, 3, 7 days)
        # to prevent data deletion during the export process.
        # Never Expire (None) → logs are never deleted, no change needed.
        retention_was_changed = False
        try:
            if original_retention is not None and original_retention < TEMP_RETENTION_DAYS:
                set_retention_policy(log_group_name, TEMP_RETENTION_DAYS)
                retention_was_changed = True
                logger.info(
                    f"  Step 2: Retention increased to {TEMP_RETENTION_DAYS} days "
                    f"(was {original_retention} days)"
                )
            elif original_retention is None:
                logger.info(
                    "  Step 2: Retention is Never Expire — no change needed"
                )
            else:
                logger.info(
                    f"  Step 2: Retention already sufficient ({original_retention} days)"
                )
        except Exception as e:
            logger.error(f"  Step 2 FAILED: Could not set retention — {e}")

        # ----- Step 3: Export to S3 with retry logic -----
        export_success = False
        last_error = None

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                logger.info(f"  Step 3: Export attempt {attempt}/{MAX_RETRIES}")

                # 3a. Create export task
                task_id = create_export_task(
                    log_group_name, start_ts, end_ts, export_date
                )
                if not task_id:
                    raise Exception("No task ID returned from create_export_task")

                # 3b. Wait for completion
                task_status = wait_for_export_completion(task_id)
                if task_status != "COMPLETED":
                    raise Exception(
                        f"Export task finished with status: {task_status}"
                    )

                # 3c. Validate files in S3
                if validate_s3_export(log_group_name, export_date):
                    export_success = True
                    break
                else:
                    raise Exception(
                        "S3 validation failed — no exported files found"
                    )

            except Exception as e:
                last_error = str(e)
                logger.error(f"  Attempt {attempt} failed: {e}")
                if attempt < MAX_RETRIES:
                    backoff = 5 * attempt
                    logger.info(f"  Waiting {backoff}s before next retry...")
                    time.sleep(backoff)

        # ----- Post-export: Success vs Failure -----
        if export_success:
            _handle_success(log_group_name, export_date, original_retention, retention_was_changed)
            results["success"] += 1
        else:
            _handle_failure(log_group_name, export_date, last_error, retention_was_changed)
            results["failed"] += 1

    logger.info(f"=== LogGroup Backup Process Completed === Results: {json.dumps(results)}")

    # Exit with non-zero code if ANY log group failed (Batch marks job as FAILED)
    if results["failed"] > 0:
        logger.error(
            f"{results['failed']} log group(s) failed — exiting with code 1 "
            f"to mark Batch job as FAILED"
        )
        sys.exit(1)

    logger.info("All log groups processed successfully — exiting with code 0")
    sys.exit(0)


# ===========================================================================
# Success / Failure handlers
# ===========================================================================
def _handle_success(log_group_name, export_date, original_retention, retention_was_changed):
    """Post-export success: reset retention (only if changed), update DynamoDB."""
    logger.info(f"  ✓ SUCCESS: {log_group_name}")

    # 1. Reset original retention period (only if we changed it)
    if retention_was_changed:
        try:
            set_retention_policy(log_group_name, original_retention)
            logger.info(f"  Reset retention to {original_retention} days")
        except Exception as e:
            logger.error(f"  WARNING: Failed to reset retention — {e}")
    else:
        logger.info("  Retention was not changed — no reset needed")

    # 2. Update DynamoDB status to COMPLETED + completion timestamp
    update_export_status(
        log_group_name,
        export_date,
        "COMPLETED",
        completion_timestamp=datetime.now(timezone.utc).isoformat(),
    )


def _handle_failure(log_group_name, export_date, error_message, retention_was_changed):
    """Post-export failure: keep retention if changed, update DynamoDB, notify."""
    logger.error(
        f"  ✗ FAILED: {log_group_name} after {MAX_RETRIES} retries — {error_message}"
    )

    # Keeps increased retention period (do NOT reset) — only relevant if changed
    if retention_was_changed:
        logger.warning(
            f"  Retention was increased to {TEMP_RETENTION_DAYS} days and is being KEPT "
            f"to prevent data loss. Manual reset may be needed after investigation."
        )
    else:
        logger.info("  Retention was not changed — no manual reset needed")

    # Update DynamoDB status to FAILED
    update_export_status(
        log_group_name,
        export_date,
        "FAILED",
        error_details=error_message,
    )

    # Log error details
    logger.error(
        json.dumps(
            {
                "event": "EXPORT_FAILURE",
                "log_group": log_group_name,
                "export_date": export_date,
                "error": error_message,
                "retries_exhausted": MAX_RETRIES,
                "retention_changed": retention_was_changed,
            }
        )
    )

    # Send SNS notification
    send_failure_notification(log_group_name, export_date, error_message, retention_was_changed)


# ===========================================================================
# Log Group Discovery
# ===========================================================================
def get_all_log_groups():
    """
    Retrieve all log groups using pagination.
    Optionally filters by LOG_GROUP_PREFIXES if configured.
    """
    all_log_groups = []

    if LOG_GROUP_PREFIXES:
        for prefix in LOG_GROUP_PREFIXES:
            paginator = logs_client.get_paginator("describe_log_groups")
            for page in paginator.paginate(logGroupNamePrefix=prefix):
                all_log_groups.extend(page.get("logGroups", []))
    else:
        paginator = logs_client.get_paginator("describe_log_groups")
        for page in paginator.paginate():
            all_log_groups.extend(page.get("logGroups", []))

    return all_log_groups


# ===========================================================================
# DynamoDB Operations
# ===========================================================================
def check_export_status(log_group_name, export_date):
    """Check DynamoDB for an existing export status entry."""
    try:
        response = tracking_table.get_item(
            Key={
                "log_group_name": log_group_name,
                "export_date": export_date,
            }
        )
        item = response.get("Item")
        return item.get("status") if item else None
    except ClientError as e:
        logger.error(f"DynamoDB get_item error: {e}")
        return None


def update_export_status(log_group_name, export_date, status, **kwargs):
    """Create or update a DynamoDB entry for the export."""
    item = {
        "log_group_name": log_group_name,
        "export_date": export_date,
        "status": status,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    if status == "IN_PROGRESS":
        item["in_progress_timestamp"] = datetime.now(timezone.utc).isoformat()

    # Store original retention (convert None → "NEVER_EXPIRE" for DynamoDB)
    if "original_retention" in kwargs:
        retention_val = kwargs["original_retention"]
        item["original_retention_days"] = (
            retention_val if retention_val is not None else "NEVER_EXPIRE"
        )

    if "completion_timestamp" in kwargs:
        item["completion_timestamp"] = kwargs["completion_timestamp"]

    if "error_details" in kwargs:
        item["error_details"] = kwargs["error_details"]

    try:
        tracking_table.put_item(Item=item)
    except ClientError as e:
        logger.error(f"DynamoDB put_item error: {e}")
        raise


# ===========================================================================
# CloudWatch Logs Retention
# ===========================================================================
def set_retention_policy(log_group_name, retention_days):
    """Set log group retention to the nearest valid value ≥ requested days."""
    valid = _nearest_valid_retention(retention_days)
    logs_client.put_retention_policy(
        logGroupName=log_group_name, retentionInDays=valid
    )
    logger.info(f"  Retention set to {valid} days for {log_group_name}")


def delete_retention_policy(log_group_name):
    """Remove retention policy (set to Never Expire)."""
    logs_client.delete_retention_policy(logGroupName=log_group_name)


def _nearest_valid_retention(days):
    """Return the smallest valid retention value that is ≥ the requested days."""
    for valid in VALID_RETENTION_DAYS:
        if valid >= days:
            return valid
    return VALID_RETENTION_DAYS[-1]  # max if requested exceeds all


# ===========================================================================
# CloudWatch Logs Export
# ===========================================================================
def create_export_task(log_group_name, start_ts, end_ts, export_date):
    """
    Create a CloudWatch Logs export task to S3.

    NOTE: AWS allows only ONE active export task per account at a time.
    If LimitExceededException occurs, waits and retries once.
    """
    safe_name = log_group_name.strip("/").replace("/", "-")
    destination_prefix = f"{EXPORT_PREFIX}/{export_date}/{safe_name}"

    try:
        response = logs_client.create_export_task(
            logGroupName=log_group_name,
            fromTime=start_ts,
            to=end_ts,
            destination=S3_BUCKET_NAME,
            destinationPrefix=destination_prefix,
        )
        task_id = response.get("taskId")
        logger.info(f"  Export task created: {task_id}")
        return task_id

    except ClientError as e:
        error_code = e.response["Error"]["Code"]

        if error_code == "LimitExceededException":
            logger.warning(
                "  Export limit exceeded (another task running). "
                "Waiting 60s before retry..."
            )
            time.sleep(60)

            # Retry once after waiting
            response = logs_client.create_export_task(
                logGroupName=log_group_name,
                fromTime=start_ts,
                to=end_ts,
                destination=S3_BUCKET_NAME,
                destinationPrefix=destination_prefix,
            )
            return response.get("taskId")

        elif error_code == "ResourceNotFoundException":
            logger.error(f"  Log group not found: {log_group_name}")
            raise

        else:
            logger.error(f"  create_export_task error: {e}")
            raise


def wait_for_export_completion(task_id):
    """
    Poll describe_export_tasks until the task reaches a terminal state
    (COMPLETED, FAILED, CANCELLED) or times out.
    """
    elapsed = 0
    while elapsed < EXPORT_TIMEOUT_SECONDS:
        try:
            response = logs_client.describe_export_tasks(taskId=task_id)
            tasks = response.get("exportTasks", [])

            if not tasks:
                logger.error(f"  Export task {task_id} not found")
                return "FAILED"

            status_code = tasks[0]["status"]["code"]
            logger.info(f"  Export task {task_id} → {status_code}")

            if status_code in ("COMPLETED", "FAILED", "CANCELLED"):
                return status_code

        except ClientError as e:
            logger.error(f"  describe_export_tasks error: {e}")
            return "FAILED"

        time.sleep(EXPORT_POLL_INTERVAL_SECONDS)
        elapsed += EXPORT_POLL_INTERVAL_SECONDS

    logger.error(
        f"  Export task {task_id} timed out after {EXPORT_TIMEOUT_SECONDS}s"
    )
    return "TIMEOUT"


# ===========================================================================
# S3 Validation
# ===========================================================================
def validate_s3_export(log_group_name, export_date):
    """Verify that at least one object exists in S3 for this export."""
    safe_name = log_group_name.strip("/").replace("/", "-")
    prefix = f"{EXPORT_PREFIX}/{export_date}/{safe_name}"

    try:
        response = s3_client.list_objects_v2(
            Bucket=S3_BUCKET_NAME,
            Prefix=prefix,
            MaxKeys=1,
        )
        has_files = response.get("KeyCount", 0) > 0
        logger.info(
            f"  S3 validation [{prefix}]: {'PASS ✓' if has_files else 'FAIL ✗'}"
        )
        return has_files

    except ClientError as e:
        logger.error(f"  S3 validation error: {e}")
        return False


# ===========================================================================
# SNS Notification
# ===========================================================================
def send_failure_notification(log_group_name, export_date, error, retention_was_changed):
    """Publish a failure notification to the SNS topic."""
    subject = f"LogGroup Backup FAILED: {log_group_name}"

    if retention_was_changed:
        retention_note = (
            f"• The log group retention period has been increased to "
            f"{TEMP_RETENTION_DAYS} days and is being KEPT to prevent data loss.\n"
            f"• After resolving the issue, manually reset retention if needed.\n"
        )
    else:
        retention_note = (
            "• The log group retention was NOT changed (was Never Expire or already sufficient).\n"
            "• No manual retention reset is needed.\n"
        )

    message = (
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"  LogGroup Backup FAILURE Notification\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"Log Group     : {log_group_name}\n"
        f"Export Date   : {export_date}\n"
        f"Retries       : {MAX_RETRIES} (all exhausted)\n"
        f"Error         : {error}\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"  ACTION REQUIRED\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"{retention_note}"
        f"• Investigate the error and retry manually if needed.\n"
        f"• Once resolved, the next scheduled run will re-attempt "
        f"this log group.\n"
    )

    try:
        sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],  # SNS subject max 100 chars
            Message=message,
        )
        logger.info(f"  SNS failure notification sent for {log_group_name}")
    except ClientError as e:
        logger.error(f"  Failed to send SNS notification: {e}")


# ===========================================================================
# Script Entry Point
# ===========================================================================
if __name__ == "__main__":
    main()
