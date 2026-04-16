# CDK Infrastructure — Multi-Stack Deployment Framework

AWS CDK (Python) project for deploying infrastructure across multiple AWS regions and environments.

---

## Project Structure

```
aws-core-infra-cdk/
├── .gitignore                                          # Git ignore rules
├── app.py                                              # CDK app entry point (DEPLOY_ENV driven)
├── cdk.json                                            # CDK project configuration
├── requirements.txt                                    # Python CDK dependencies
├── README.md                                           # ← You are here
│
└── cdk_project/
    ├── __init__.py
    ├── config/
    │   ├── environment_config_dev.json                  # Dev environment settings
    │   ├── environment_config_sqa.json                  # SQA environment settings (create as needed)
    │   └── environment_config_prod.json                 # Prod environment settings (create as needed)
    │
    └── loggroup_backup/                                 # LogGroup Backup module (see module README)
        ├── README.md                                    # ← Module-specific documentation
        └── ...
```

Each subdirectory under `cdk_project/` is a self-contained **stack module** with its own config, code, and README. Add new modules by creating a new directory, defining a Stack class, and wiring it into `app.py`.

---

## How It Works

### Environment-Driven Deployment

The `DEPLOY_ENV` environment variable controls which configuration is loaded and which stacks are deployed:

```bash
export DEPLOY_ENV=dev     # Load environment_config_dev.json
export DEPLOY_ENV=sqa     # Load environment_config_sqa.json
export DEPLOY_ENV=prod    # Load environment_config_prod.json
```

### Environment Config — `cdk_project/config/environment_config_{env}.json`

Each environment config defines **two regions** and an **enabled_stacks** map:

```json
{
    "environments": {
        "primary": {
            "account": "123456789",
            "region": "ca-central-1"
        },
        "alternative": {
            "account": "123456789",
            "region": "us-east-1"
        }
    },
    "enabled_stacks": {
        "loggroup_backup": true,
        "loggroup_backup_alternative": false
    }
}
```

| Field | Purpose |
|-------|---------|
| `environments.primary` | Account + region for the primary deployment |
| `environments.alternative` | Account + region for the alternative (secondary) deployment |
| `enabled_stacks` | Toggle each stack on/off (`true`/`false`). Disabled stacks are completely skipped. |

### Stack Naming Convention

| Environment | Stack Name Pattern |
|-------------|-------------------|
| `dev` | `DevLogGroupBackup`, `DevLogGroupBackupAlternative` |
| `sqa` | `LogGroupBackup`, `LogGroupBackupAlternative` (no prefix) |
| `prod` | `ProdLogGroupBackup`, `ProdLogGroupBackupAlternative` |

### app.py — Entry Point

`app.py` reads `DEPLOY_ENV`, loads the environment config, and conditionally creates stacks for each enabled module. To add a new stack module:

1. Create a directory under `cdk_project/` (e.g., `cdk_project/my_new_stack/`)
2. Define a Stack class in a Python file
3. Import and instantiate it in `app.py` under a new `enabled_stacks` flag
4. Add its config files under its own `config/` directory

---

## Prerequisites

- **Python** 3.9+
- **Node.js** 16+ (for AWS CDK CLI)
- **AWS CDK CLI**: `npm install -g aws-cdk`
- **AWS credentials** configured (`aws configure` or IAM role)

---

## Common Commands

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Bootstrap (first time per account/region)

```bash
export DEPLOY_ENV=dev

# Bootstrap primary region
cdk bootstrap aws://<ACCOUNT_ID>/<PRIMARY_REGION>

# Bootstrap alternative region (if deploying there)
cdk bootstrap aws://<ACCOUNT_ID>/<ALTERNATIVE_REGION>
```

### Synthesize & Review

```bash
export DEPLOY_ENV=dev
cdk synth    # Generate CloudFormation templates
cdk diff     # Review changes before deploying
```

### Deploy

```bash
export DEPLOY_ENV=dev
cdk deploy --all    # Deploy all enabled stacks
```

### Destroy

```bash
export DEPLOY_ENV=dev
cdk destroy --all
```

> **Note**: Resources with `RemovalPolicy.RETAIN` (e.g., S3 buckets, DynamoDB tables) are **not** deleted on `cdk destroy`. Remove them manually from the AWS Console if needed.

---

## Multi-Environment Deployment

```bash
# Dev
export DEPLOY_ENV=dev && cdk deploy --all

# SQA
export DEPLOY_ENV=sqa && cdk deploy --all

# Production
export DEPLOY_ENV=prod && cdk deploy --all
```

Each environment requires:
- `cdk_project/config/environment_config_{env}.json`
- Stack-specific config files within each module's `config/` directory

---

## Stack Modules

| Module | Directory | Description |
|--------|-----------|-------------|
| LogGroup Backup | `cdk_project/loggroup_backup/` | CloudWatch Log Group backup to S3 using AWS Batch (Fargate Spot) |

See each module's `README.md` for detailed documentation, architecture, config parameters, and deployment steps.
