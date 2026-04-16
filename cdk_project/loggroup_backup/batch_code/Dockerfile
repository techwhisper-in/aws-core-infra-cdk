# -------------------------------------------------------------------
# LogGroup Backup — Batch Job Container
#
# Lightweight Python image with boto3 for running the backup
# script on AWS Batch (Fargate Spot).
# -------------------------------------------------------------------
FROM python:3.12-slim

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY loggroup_backup_handler.py .

# Run the backup script
CMD ["python", "loggroup_backup_handler.py"]
