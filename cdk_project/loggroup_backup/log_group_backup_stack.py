"""
LogGroup Backup to S3 Intelligent-Tiering — CDK Stack

This stack provisions all infrastructure required to automate CloudWatch
LogGroup backups to S3 with Intelligent-Tiering storage class.

Resources created:
  - S3 Bucket with Intelligent-Tiering lifecycle rule
  - DynamoDB Table for export status tracking
  - SNS Topic + Email subscription(s) for failure notifications
  - Lambda Function for export orchestration
  - EventBridge Rule for scheduled execution
  - CloudWatch Alarm on Lambda errors

All resource properties are driven by the stack-specific config JSON file.
No code changes should be needed for routine operational changes.
"""

import json
import os

from aws_cdk import (
    Stack,
    Duration,
    RemovalPolicy,
    CfnOutput,
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
    aws_lambda as lambda_,
    aws_iam as iam,
    aws_events as events,
    aws_events_targets as targets,
    aws_sns as sns,
    aws_sns_subscriptions as subscriptions,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
)
from constructs import Construct

# ---------------------------------------------------------------------------
# Lookup maps — translate config string values to CDK enum values
# ---------------------------------------------------------------------------
RUNTIME_MAP = {
    "PYTHON_3_8": lambda_.Runtime.PYTHON_3_8,
    "PYTHON_3_9": lambda_.Runtime.PYTHON_3_9,
    "PYTHON_3_10": lambda_.Runtime.PYTHON_3_10,
    "PYTHON_3_11": lambda_.Runtime.PYTHON_3_11,
    "PYTHON_3_12": lambda_.Runtime.PYTHON_3_12,
    "PYTHON_3_13": lambda_.Runtime.PYTHON_3_13,
}

ENCRYPTION_MAP = {
    "S3_MANAGED": s3.BucketEncryption.S3_MANAGED,
    "KMS_MANAGED": s3.BucketEncryption.KMS_MANAGED,
    "KMS": s3.BucketEncryption.KMS,
    "UNENCRYPTED": s3.BucketEncryption.UNENCRYPTED,
}

BILLING_MODE_MAP = {
    "PAY_PER_REQUEST": dynamodb.BillingMode.PAY_PER_REQUEST,
    "PROVISIONED": dynamodb.BillingMode.PROVISIONED,
}


class LogGroupBackup(Stack):
    """CDK Stack for LogGroup Backup automation.

    All resource properties are read from the config JSON file passed
    via the ``config_file`` parameter. This allows operational changes
    (runtime version, memory, schedule, emails, etc.) without touching code.
    """

    def __init__(self, scope: Construct, construct_id: str, config_file: str, **kwargs):
        super().__init__(scope, construct_id, **kwargs)

        # ---------------------------------------------------------------
        # Load stack-specific configuration
        # ---------------------------------------------------------------
        config_path = os.path.join(
            os.path.dirname(__file__), "config", config_file
        )
        with open(config_path, "r") as f:
            config = json.load(f)

        # --- S3 ---
        s3_bucket_name = config["s3_bucket_name"]
        s3_versioned = config.get("s3_versioned", True)
        s3_encryption_key = config.get("s3_encryption", "S3_MANAGED")
        s3_encryption = ENCRYPTION_MAP.get(s3_encryption_key, s3.BucketEncryption.S3_MANAGED)

        # --- DynamoDB ---
        dynamodb_table_name = config.get("dynamodb_table_name", "LogGroupExportTracker")
        dynamodb_billing_key = config.get("dynamodb_billing_mode", "PAY_PER_REQUEST")
        dynamodb_billing = BILLING_MODE_MAP.get(dynamodb_billing_key, dynamodb.BillingMode.PAY_PER_REQUEST)
        dynamodb_pitr = config.get("dynamodb_point_in_time_recovery", True)

        # --- SNS ---
        sns_emails_raw = config.get("sns_emails", "")
        sns_emails = [e.strip() for e in sns_emails_raw.split(",") if e.strip()] if sns_emails_raw else []
        sns_topic_display_name = config.get("sns_topic_display_name", "LogGroup Backup Failure Notifications")

        # --- Lambda ---
        lambda_function_name = config.get("lambda_function_name", "loggroup-backup-handler")
        lambda_runtime_key = config.get("lambda_runtime", "PYTHON_3_12")
        lambda_runtime = RUNTIME_MAP.get(lambda_runtime_key, lambda_.Runtime.PYTHON_3_12)
        lambda_memory_size = config.get("lambda_memory_size", 256)
        lambda_timeout_minutes = config.get("lambda_timeout_minutes", 15)
        lambda_handler = config.get("lambda_handler", "loggroup_backup_handler.lambda_handler")
        lambda_description = config.get("lambda_description", "Orchestrates CloudWatch LogGroup export to S3 Intelligent-Tiering")

        # --- EventBridge ---
        schedule_expression = config.get("schedule_expression", "cron(0 2 * * ? *)")
        eventbridge_rule_description = config.get("eventbridge_rule_description", "Triggers LogGroup backup Lambda on schedule")

        # --- CloudWatch Alarm ---
        alarm_evaluation_periods = config.get("alarm_evaluation_periods", 1)
        alarm_threshold = config.get("alarm_threshold", 1)
        alarm_period_minutes = config.get("alarm_period_minutes", 5)
        alarm_description = config.get("alarm_description", "Alarm when LogGroup backup Lambda encounters errors")

        # --- Export settings (passed to Lambda as env vars) ---
        export_prefix = config.get("export_prefix", "loggroup-exports")
        temp_retention_days = config.get("temp_retention_days", 30)
        log_group_prefixes = config.get("log_group_prefixes", [])
        full_export_mode = config.get("full_export_mode", False)
        export_days_back = config.get("export_days_back", 1)
        max_retries = config.get("max_retries", 3)
        export_poll_interval = config.get("export_poll_interval_seconds", 10)
        export_timeout = config.get("export_timeout_seconds", 300)

        # ---------------------------------------------------------------
        # S3 Bucket — Intelligent-Tiering
        # ---------------------------------------------------------------
        backup_bucket = s3.Bucket(
            self,
            "LogGroupBackupBucket",
            bucket_name=s3_bucket_name,
            encryption=s3_encryption,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            versioned=s3_versioned,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="IntelligentTieringTransition",
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INTELLIGENT_TIERING,
                            transition_after=Duration.days(0),
                        )
                    ],
                )
            ],
        )

        # S3 Bucket Policy — CloudWatch Logs needs permission to write
        backup_bucket.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowCloudWatchLogsGetBucketAcl",
                effect=iam.Effect.ALLOW,
                principals=[
                    iam.ServicePrincipal(
                        f"logs.{self.region}.amazonaws.com"
                    )
                ],
                actions=["s3:GetBucketAcl"],
                resources=[backup_bucket.bucket_arn],
                conditions={
                    "StringEquals": {
                        "aws:SourceAccount": self.account,
                    }
                },
            )
        )
        backup_bucket.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowCloudWatchLogsPutObject",
                effect=iam.Effect.ALLOW,
                principals=[
                    iam.ServicePrincipal(
                        f"logs.{self.region}.amazonaws.com"
                    )
                ],
                actions=["s3:PutObject"],
                resources=[f"{backup_bucket.bucket_arn}/*"],
                conditions={
                    "StringEquals": {
                        "s3:x-amz-acl": "bucket-owner-full-control",
                        "aws:SourceAccount": self.account,
                    }
                },
            )
        )

        # ---------------------------------------------------------------
        # DynamoDB Table — Export Status Tracker
        # ---------------------------------------------------------------
        tracking_table = dynamodb.Table(
            self,
            "LogGroupExportTracker",
            table_name=dynamodb_table_name,
            partition_key=dynamodb.Attribute(
                name="log_group_name",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="export_date",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb_billing,
            removal_policy=RemovalPolicy.RETAIN,
            point_in_time_recovery=dynamodb_pitr,
        )

        # ---------------------------------------------------------------
        # SNS Topic — Failure Notifications
        # ---------------------------------------------------------------
        notification_topic = sns.Topic(
            self,
            "LogGroupBackupNotifications",
            display_name=sns_topic_display_name,
        )

        # Subscribe all comma-separated email addresses
        for email in sns_emails:
            notification_topic.add_subscription(
                subscriptions.EmailSubscription(email)
            )

        # ---------------------------------------------------------------
        # Lambda IAM Role
        # ---------------------------------------------------------------
        lambda_role = iam.Role(
            self,
            "LogGroupBackupLambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                ),
            ],
        )

        # CloudWatch Logs permissions (describe, export, retention)
        lambda_role.add_to_policy(
            iam.PolicyStatement(
                sid="CloudWatchLogsExportPermissions",
                effect=iam.Effect.ALLOW,
                actions=[
                    "logs:DescribeLogGroups",
                    "logs:CreateExportTask",
                    "logs:DescribeExportTasks",
                    "logs:PutRetentionPolicy",
                    "logs:DeleteRetentionPolicy",
                ],
                resources=["*"],
            )
        )

        # Grant DynamoDB read/write
        tracking_table.grant_read_write_data(lambda_role)

        # Grant S3 read/write (for validation)
        backup_bucket.grant_read_write(lambda_role)

        # Grant SNS publish
        notification_topic.grant_publish(lambda_role)

        # ---------------------------------------------------------------
        # Lambda Function — Export Orchestration
        # ---------------------------------------------------------------
        backup_lambda = lambda_.Function(
            self,
            "LogGroupBackupHandler",
            function_name=lambda_function_name,
            runtime=lambda_runtime,
            handler=lambda_handler,
            code=lambda_.Code.from_asset(
                os.path.join(os.path.dirname(__file__), "lambda_code")
            ),
            role=lambda_role,
            timeout=Duration.minutes(lambda_timeout_minutes),
            memory_size=lambda_memory_size,
            environment={
                "S3_BUCKET_NAME": s3_bucket_name,
                "DYNAMODB_TABLE_NAME": dynamodb_table_name,
                "SNS_TOPIC_ARN": notification_topic.topic_arn,
                "EXPORT_PREFIX": export_prefix,
                "TEMP_RETENTION_DAYS": str(temp_retention_days),
                "LOG_GROUP_PREFIXES": json.dumps(log_group_prefixes),
                "FULL_EXPORT_MODE": str(full_export_mode).lower(),
                "EXPORT_DAYS_BACK": str(export_days_back),
                "MAX_RETRIES": str(max_retries),
                "EXPORT_POLL_INTERVAL_SECONDS": str(export_poll_interval),
                "EXPORT_TIMEOUT_SECONDS": str(export_timeout),
            },
            description=lambda_description,
        )

        # ---------------------------------------------------------------
        # EventBridge Rule — Scheduled Trigger
        # ---------------------------------------------------------------
        schedule_rule = events.Rule(
            self,
            "LogGroupBackupSchedule",
            schedule=events.Schedule.expression(schedule_expression),
            description=eventbridge_rule_description,
        )
        schedule_rule.add_target(targets.LambdaFunction(backup_lambda))

        # ---------------------------------------------------------------
        # CloudWatch Alarm — Lambda Errors
        # ---------------------------------------------------------------
        error_alarm = cloudwatch.Alarm(
            self,
            "LogGroupBackupErrorAlarm",
            metric=backup_lambda.metric_errors(
                period=Duration.minutes(alarm_period_minutes),
                statistic="Sum",
            ),
            evaluation_periods=alarm_evaluation_periods,
            threshold=alarm_threshold,
            alarm_description=alarm_description,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        error_alarm.add_alarm_action(cw_actions.SnsAction(notification_topic))

        # ---------------------------------------------------------------
        # Stack Outputs
        # ---------------------------------------------------------------
        CfnOutput(self, "BackupBucketName", value=backup_bucket.bucket_name)
        CfnOutput(self, "DynamoDBTableName", value=tracking_table.table_name)
        CfnOutput(self, "SNSTopicArn", value=notification_topic.topic_arn)
        CfnOutput(self, "LambdaFunctionName", value=backup_lambda.function_name)
        CfnOutput(self, "EventBridgeRuleName", value=schedule_rule.rule_name)
