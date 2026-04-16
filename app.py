#!/usr/bin/env python3
"""
CDK App Entry Point — LogGroup Backup Infrastructure (AWS Batch / Fargate Spot)

Reads DEPLOY_ENV environment variable to determine which config to load,
then conditionally deploys enabled stacks.

Usage:
    export DEPLOY_ENV=dev
    cdk synth
    cdk deploy
"""

import os
import json
import aws_cdk as cdk
from aws_cdk import App, Environment

# Import all stacks directly (no dynamic imports)
from cdk_project.loggroup_backup.log_group_backup_stack import LogGroupBackup

# ---------------------------------------------------------------------------
# Environment Resolution
# ---------------------------------------------------------------------------
deploy_env = os.environ.get("DEPLOY_ENV")
if not deploy_env:
    raise ValueError("DEPLOY_ENV environment variable must be set")

print(f"Selected environment: {deploy_env}")


# Helper function to generate stack names (keep original names for SQA, add prefix for others)
def get_stack_name(base_name: str) -> str:
    if deploy_env == "sqa":
        return base_name
    return f"{deploy_env.capitalize()}{base_name}"


# ---------------------------------------------------------------------------
# Load Configuration
# ---------------------------------------------------------------------------
config_path = f"cdk_project/config/environment_config_{deploy_env}.json"
if not os.path.exists(config_path):
    raise FileNotFoundError(f"Configuration file not found: {config_path}")

with open(config_path, "r") as f:
    env_config = json.load(f)

# ---------------------------------------------------------------------------
# Initialize CDK App
# ---------------------------------------------------------------------------
app = App()

primary_env = Environment(**env_config["environments"]["primary"])
alternative_env = Environment(**env_config["environments"]["alternative"])

# Get enabled stacks configuration (defaults to False if not specified)
enabled_stacks = env_config.get("enabled_stacks", {})

print(f"\n=== Initializing CDK Deployment for {deploy_env.upper()} ===")
print(f"Primary Region: {primary_env.region} | Account: {primary_env.account}")
print(f"Alternative Region: {alternative_env.region} | Account: {alternative_env.account}\n")

# Initialize stack variables
loggroup_backup_stack = None
loggroup_backup_alternative_stack = None

# ---------------------------------------------------------------------------
# === LOGGROUP BACKUP STACK (PRIMARY REGION) ===
# ---------------------------------------------------------------------------
if enabled_stacks.get("loggroup_backup", False):
    print(f"[LogGroupBackup] Deploying to {primary_env.region}")
    loggroup_backup_stack = LogGroupBackup(
        app,
        get_stack_name("LogGroupBackup"),
        config_file=f"loggroupbackup_config_{deploy_env}.json",
        env=primary_env,
    )
else:
    print("[LogGroupBackup] Skipped (disabled in config)")

# ---------------------------------------------------------------------------
# === LOGGROUP BACKUP STACK (ALTERNATIVE REGION) ===
# ---------------------------------------------------------------------------
if enabled_stacks.get("loggroup_backup_alternative", False):
    print(f"[LogGroupBackupAlternative] Deploying to {alternative_env.region}")
    loggroup_backup_alternative_stack = LogGroupBackup(
        app,
        get_stack_name("LogGroupBackupAlternative"),
        config_file=f"loggroupbackup_alternative_config_{deploy_env}.json",
        env=alternative_env,
    )
else:
    print("[LogGroupBackupAlternative] Skipped (disabled in config)")

# ---------------------------------------------------------------------------
# Synthesize
# ---------------------------------------------------------------------------
app.synth()
