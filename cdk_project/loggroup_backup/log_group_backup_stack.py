"""
LogGroup Backup to S3 Intelligent-Tiering — CDK Stack (AWS Batch / Fargate Spot)

This stack provisions all infrastructure required to automate CloudWatch
LogGroup backups to S3 with Intelligent-Tiering storage class.

Resources created:
  - S3 Bucket with Intelligent-Tiering lifecycle rule
  - DynamoDB Table for export status tracking
  - SNS Topic + Email subscription(s) for failure notifications
  - AWS Batch Compute Environment (Fargate Spot)
  - AWS Batch Job Queue
  - AWS Batch Job Definition (Docker container)
  - Batch Job Role (IAM) — permissions for Logs, S3, DynamoDB, SNS
  - Batch Execution Role (IAM) — ECS/Fargate permissions
  - EventBridge Rule for scheduled Batch job submission
  - CloudWatch Alarm on Batch job failures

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
    Size,
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_events as events,
    aws_events_targets as targets,
    aws_sns as sns,
    aws_sns_subscriptions as subscriptions,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_batch as batch,
    aws_ecs as ecs,
    aws_ec2 as ec2,
    aws_ecr as ecr,
    aws_logs as logs,
)
from constructs import Construct

# ---------------------------------------------------------------------------
# Lookup maps — translate config string values to CDK enum values
# ---------------------------------------------------------------------------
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

REMOVAL_POLICY_MAP = {
    "RETAIN": RemovalPolicy.RETAIN,
    "DESTROY": RemovalPolicy.DESTROY,
    "SNAPSHOT": RemovalPolicy.SNAPSHOT,
}

TAG_MUTABILITY_MAP = {
    "MUTABLE": ecr.TagMutability.MUTABLE,
    "IMMUTABLE": ecr.TagMutability.IMMUTABLE,
}


class LogGroupBackup(Stack):
    """CDK Stack for LogGroup Backup automation using AWS Batch (Fargate Spot).

    All resource properties are read from the config JSON file passed
    via the ``config_file`` parameter. This allows operational changes
    (schedule, emails, vCPU, memory, etc.) without touching code.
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

        # --- VPC (user-provided) ---
        vpc_id = config["vpc_id"]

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

        # --- ECR ---
        ecr_repository_name = config.get("ecr_repository_name", "loggroup-backup-batch")
        ecr_image_tag = config.get("ecr_image_tag", "latest")
        ecr_scan_on_push = config.get("ecr_scan_on_push", True)
        ecr_max_image_count = config.get("ecr_max_image_count", 5)
        ecr_removal_key = config.get("ecr_removal_on_delete", "RETAIN")
        ecr_removal_policy = REMOVAL_POLICY_MAP.get(ecr_removal_key, RemovalPolicy.RETAIN)

        # --- Batch ---
        batch_job_definition_name = config.get("batch_job_definition_name", "loggroup-backup-job")
        batch_vcpus = config.get("batch_vcpus", 1)
        batch_memory_mib = config.get("batch_memory_mib", 2048)
        batch_timeout_minutes = config.get("batch_timeout_minutes", 120)
        batch_compute_env_name = config.get("batch_compute_env_name", "loggroup-backup-compute")
        batch_job_queue_name = config.get("batch_job_queue_name", "loggroup-backup-queue")
        batch_max_vcpus = config.get("batch_max_vcpus", 4)
        batch_assign_public_ip = config.get("batch_assign_public_ip", True)
        batch_job_description = config.get("batch_job_description", "Orchestrates CloudWatch LogGroup export to S3 Intelligent-Tiering")
        batch_use_spot = config.get("batch_use_spot", True)

        # --- EventBridge ---
        schedule_expression = config.get("schedule_expression", "cron(0 2 * * ? *)")
        eventbridge_rule_description = config.get("eventbridge_rule_description", "Triggers LogGroup backup Batch job on schedule")

        # --- CloudWatch Alarm ---
        alarm_evaluation_periods = config.get("alarm_evaluation_periods", 1)
        alarm_threshold = config.get("alarm_threshold", 1)
        alarm_period_minutes = config.get("alarm_period_minutes", 5)
        alarm_description = config.get("alarm_description", "Alarm when LogGroup backup Batch job fails")

        # --- Export settings (passed to container as env vars) ---
        export_prefix = config.get("export_prefix", "loggroup-exports")
        temp_retention_days = config.get("temp_retention_days", 30)
        log_group_prefixes = config.get("log_group_prefixes", [])
        full_export_mode = config.get("full_export_mode", False)
        export_days_back = config.get("export_days_back", 1)
        max_retries = config.get("max_retries", 3)
        export_poll_interval = config.get("export_poll_interval_seconds", 10)
        export_timeout = config.get("export_timeout_seconds", 300)

        # ---------------------------------------------------------------
        # VPC Lookup (user-provided VPC ID)
        # ---------------------------------------------------------------
        vpc = ec2.Vpc.from_lookup(
            self,
            "ExistingVpc",
            vpc_id=vpc_id,
        )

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
        # Batch Execution Role (for ECS/Fargate to pull images, write logs)
        # ---------------------------------------------------------------
        batch_execution_role = iam.Role(
            self,
            "BatchExecutionRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AmazonECSTaskExecutionRolePolicy"
                ),
            ],
        )

        # ---------------------------------------------------------------
        # Batch Job Role (permissions for the backup script)
        # ---------------------------------------------------------------
        batch_job_role = iam.Role(
            self,
            "BatchJobRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
        )

        # CloudWatch Logs permissions (describe, export, retention)
        batch_job_role.add_to_policy(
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
        tracking_table.grant_read_write_data(batch_job_role)

        # Grant S3 read/write (for validation)
        backup_bucket.grant_read_write(batch_job_role)

        # Grant SNS publish
        notification_topic.grant_publish(batch_job_role)

        # ---------------------------------------------------------------
        # ECR Repository — Docker Image Storage
        # ---------------------------------------------------------------
        ecr_repository = ecr.Repository(
            self,
            "BatchImageRepo",
            repository_name=ecr_repository_name,
            image_scan_on_push=ecr_scan_on_push,
            removal_policy=ecr_removal_policy,
            lifecycle_rules=[
                ecr.LifecycleRule(
                    description="Keep only the last N images",
                    max_image_count=ecr_max_image_count,
                ),
            ],
        )

        # Grant Execution Role permission to pull from ECR
        ecr_repository.grant_pull(batch_execution_role)

        # ---------------------------------------------------------------
        # CloudWatch Log Group for Batch Job
        # ---------------------------------------------------------------
        batch_log_group = logs.LogGroup(
            self,
            "BatchJobLogGroup",
            log_group_name=f"/aws/batch/{batch_job_definition_name}",
            retention=logs.RetentionDays.ONE_MONTH,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ---------------------------------------------------------------
        # Batch Compute Environment — Fargate (Spot or On-Demand)
        # ---------------------------------------------------------------
        compute_environment = batch.FargateComputeEnvironment(
            self,
            "LogGroupBackupComputeEnv",
            compute_environment_name=batch_compute_env_name,
            vpc=vpc,
            max_v_cpus=batch_max_vcpus,
            spot=batch_use_spot,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PUBLIC
                if batch_assign_public_ip
                else ec2.SubnetType.PRIVATE_WITH_EGRESS,
            ),
        )

        # ---------------------------------------------------------------
        # Batch Job Queue
        # ---------------------------------------------------------------
        job_queue = batch.JobQueue(
            self,
            "LogGroupBackupJobQueue",
            job_queue_name=batch_job_queue_name,
            priority=1,
        )
        job_queue.add_compute_environment(compute_environment, order=1)

        # ---------------------------------------------------------------
        # Batch Job Definition — Fargate Container
        # ---------------------------------------------------------------
        job_definition = batch.EcsJobDefinition(
            self,
            "LogGroupBackupJobDef",
            job_definition_name=batch_job_definition_name,
            timeout=Duration.minutes(batch_timeout_minutes),
            container=batch.EcsFargateContainerDefinition(
                self,
                "LogGroupBackupContainer",
                image=ecs.ContainerImage.from_ecr_repository(
                    ecr_repository, tag=ecr_image_tag
                ),
                cpu=batch_vcpus,
                memory=Size.mebibytes(batch_memory_mib),
                execution_role=batch_execution_role,
                job_role=batch_job_role,
                fargate_platform_version=ecs.FargatePlatformVersion.LATEST,
                assign_public_ip=batch_assign_public_ip,
                logging=ecs.LogDrivers.aws_logs(
                    stream_prefix="loggroup-backup",
                    log_group=batch_log_group,
                ),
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
            ),
        )

        # ---------------------------------------------------------------
        # EventBridge Rule — Scheduled Trigger (submits Batch job)
        # ---------------------------------------------------------------
        # EventBridge needs IAM role to submit Batch jobs
        eventbridge_batch_role = iam.Role(
            self,
            "EventBridgeBatchRole",
            assumed_by=iam.ServicePrincipal("events.amazonaws.com"),
        )

        eventbridge_batch_role.add_to_policy(
            iam.PolicyStatement(
                sid="AllowBatchSubmitJob",
                effect=iam.Effect.ALLOW,
                actions=["batch:SubmitJob"],
                resources=[
                    job_definition.job_definition_arn,
                    job_queue.job_queue_arn,
                ],
            )
        )

        schedule_rule = events.Rule(
            self,
            "LogGroupBackupSchedule",
            schedule=events.Schedule.expression(schedule_expression),
            description=eventbridge_rule_description,
        )
        schedule_rule.add_target(
            targets.BatchJob(
                job_queue_arn=job_queue.job_queue_arn,
                job_queue_scope=job_queue,
                job_definition_arn=job_definition.job_definition_arn,
                job_definition_scope=job_definition,
                job_name="loggroup-backup-scheduled",
            )
        )

        # ---------------------------------------------------------------
        # CloudWatch Alarm — Batch Job Failures
        # ---------------------------------------------------------------
        # Custom metric for Batch job failures
        failed_job_metric = cloudwatch.Metric(
            namespace="AWS/Batch",
            metric_name="FailedJobCount",
            dimensions_map={
                "JobQueue": batch_job_queue_name,
            },
            period=Duration.minutes(alarm_period_minutes),
            statistic="Sum",
        )

        error_alarm = cloudwatch.Alarm(
            self,
            "LogGroupBackupErrorAlarm",
            metric=failed_job_metric,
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
        CfnOutput(self, "ECRRepositoryUri", value=ecr_repository.repository_uri)
        CfnOutput(self, "ECRRepositoryName", value=ecr_repository.repository_name)
        CfnOutput(self, "BatchJobDefinitionArn", value=job_definition.job_definition_arn)
        CfnOutput(self, "BatchJobQueueArn", value=job_queue.job_queue_arn)
        CfnOutput(self, "BatchComputeEnvArn", value=compute_environment.compute_environment_arn)
        CfnOutput(self, "EventBridgeRuleName", value=schedule_rule.rule_name)
        CfnOutput(self, "VpcId", value=vpc.vpc_id)
