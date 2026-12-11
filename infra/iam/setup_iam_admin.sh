#!/usr/bin/env bash
# One-shot idempotent IAM setup script for AWS CloudShell or an Admin AWS CLI profile.
# Creates/updates EMR Serverless execution roles and grants required permissions to
# IAM user `wiki-obs-dev` and EC2 instance role `wiki-obs-compute-role`.
set -euo pipefail

ACCOUNT_ID="${ACCOUNT_ID:?ERROR: ACCOUNT_ID is required}"
REGION="${AWS_REGION:-ap-southeast-2}"
BUCKET="${BUCKET:-wiki-obs-lakehouse-${ACCOUNT_ID}}"
DEV_USER="${DEV_USER:-wiki-obs-dev}"
COMPUTE_ROLE="${COMPUTE_ROLE:-wiki-obs-compute-role}"
BATCH_ROLE="${BATCH_ROLE:-wiki-obs-emr-execution-role}"
STREAM_ROLE="${STREAM_ROLE:-wiki-obs-emr-stream-execution-role}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

cat > "${TMP_DIR}/emr_trust.json" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "emr-serverless.amazonaws.com"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "aws:SourceAccount": "${ACCOUNT_ID}"
        }
      }
    }
  ]
}
EOF

cat > "${TMP_DIR}/dev_policy.json" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "emr-serverless:*",
        "lambda:ListFunctions",
        "scheduler:ListSchedules",
        "servicequotas:*"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": ["glue:CreateDatabase", "glue:DeleteDatabase", "glue:Get*"],
      "Resource": [
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:catalog",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/silver",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/gold",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/streaming",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/silver/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/gold/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/streaming/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["iam:GetRole", "iam:PassRole"],
      "Resource": "arn:aws:iam::${ACCOUNT_ID}:role/wiki-obs-*"
    },
    {
      "Effect": "Allow",
      "Action": "iam:CreateServiceLinkedRole",
      "Resource": "arn:aws:iam::${ACCOUNT_ID}:role/aws-service-role/emr-serverless.amazonaws.com/*",
      "Condition": {"StringEquals": {"iam:AWSServiceName": "emr-serverless.amazonaws.com"}}
    },
    {
      "Effect": "Allow",
      "Action": ["lambda:*", "scheduler:*", "iam:*Role*", "iam:TagRole", "budgets:*"],
      "Resource": [
        "arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:wiki-obs-*",
        "arn:aws:scheduler:${REGION}:${ACCOUNT_ID}:schedule/default/wiki-obs-*",
        "arn:aws:iam::${ACCOUNT_ID}:role/wiki-obs-*-watchdog-*",
        "arn:aws:budgets::${ACCOUNT_ID}:budget/wiki-obs-*"
      ]
    }
  ]
}
EOF

cat > "${TMP_DIR}/batch_exec_policy.json" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListLakehouseBucketPrefixes",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::${BUCKET}"
    },
    {
      "Sid": "ReadRawJobsAndJars",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET}/raw/pageviews/*",
        "arn:aws:s3:::${BUCKET}/jobs/*",
        "arn:aws:s3:::${BUCKET}/jars/*"
      ]
    },
    {
      "Sid": "ReadWriteWarehouseLogsLocksAndManifests",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET}/iceberg-warehouse-glue/*",
        "arn:aws:s3:::${BUCKET}/iceberg-warehouse/*",
        "arn:aws:s3:::${BUCKET}/emr-logs/*",
        "arn:aws:s3:::${BUCKET}/locks/*",
        "arn:aws:s3:::${BUCKET}/manifests/*"
      ]
    },
    {
      "Sid": "GlueCatalogSilverAndGold",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:CreateTable",
        "glue:GetTable",
        "glue:GetTables",
        "glue:UpdateTable",
        "glue:DeleteTable",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:catalog",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/silver",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/gold",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/silver/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/gold/*"
      ]
    }
  ]
}
EOF

cat > "${TMP_DIR}/stream_exec_policy.json" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListLakehouseBucket",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::${BUCKET}"
    },
    {
      "Sid": "ReadStreamJobsAndJars",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET}/jobs/*",
        "arn:aws:s3:::${BUCKET}/jars/*"
      ]
    },
    {
      "Sid": "ReadWriteStreamCheckpointsWarehouseAndLogs",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": [
        "arn:aws:s3:::${BUCKET}/checkpoints/*",
        "arn:aws:s3:::${BUCKET}/iceberg-warehouse-glue/*",
        "arn:aws:s3:::${BUCKET}/iceberg-warehouse/*",
        "arn:aws:s3:::${BUCKET}/manifests/*",
        "arn:aws:s3:::${BUCKET}/emr-logs/*"
      ]
    },
    {
      "Sid": "GlueCatalogStreamingAndSilver",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:CreateTable",
        "glue:GetTable",
        "glue:GetTables",
        "glue:UpdateTable",
        "glue:DeleteTable",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:catalog",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/streaming",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/silver",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/streaming/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/silver/*"
      ]
    }
  ]
}
EOF

cat > "${TMP_DIR}/compute_coordinator_policy.json" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CoordinatorEmrControl",
      "Effect": "Allow",
      "Action": [
        "emr-serverless:GetApplication",
        "emr-serverless:ListApplications",
        "emr-serverless:StartApplication",
        "emr-serverless:StopApplication",
        "emr-serverless:StartJobRun",
        "emr-serverless:GetJobRun",
        "emr-serverless:ListJobRuns",
        "emr-serverless:CancelJobRun",
        "emr-serverless:TagResource"
      ],
      "Resource": "*"
    },
    {
      "Sid": "CoordinatorPassEmrRoles",
      "Effect": "Allow",
      "Action": [
        "iam:PassRole"
      ],
      "Resource": [
        "arn:aws:iam::${ACCOUNT_ID}:role/${BATCH_ROLE}",
        "arn:aws:iam::${ACCOUNT_ID}:role/${STREAM_ROLE}",
        "arn:aws:iam::${ACCOUNT_ID}:role/wiki-obs-*-watchdog-*"
      ]
    },
    {
      "Sid": "CoordinatorWatchdogSchedules",
      "Effect": "Allow",
      "Action": [
        "scheduler:CreateSchedule",
        "scheduler:DeleteSchedule",
        "scheduler:GetSchedule",
        "scheduler:ListSchedules"
      ],
      "Resource": [
        "arn:aws:scheduler:${REGION}:${ACCOUNT_ID}:schedule/default/wiki-obs-*"
      ]
    },
    {
      "Sid": "CoordinatorGlueCatalog",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:DeleteTable"
      ],
      "Resource": [
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:catalog",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/silver",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/gold",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:database/streaming",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/silver/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/gold/*",
        "arn:aws:glue:${REGION}:${ACCOUNT_ID}:table/streaming/*"
      ]
    },
    {
      "Sid": "CoordinatorLakehouseS3",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::${BUCKET}"
    },
    {
      "Sid": "CoordinatorLakehouseObjects",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::${BUCKET}/*"
    }
  ]
}
EOF

echo "=== Caller identity ==="
aws sts get-caller-identity

echo "=== Ensuring EMR Serverless service-linked role ==="
aws iam create-service-linked-role --aws-service-name emr-serverless.amazonaws.com >/dev/null 2>&1 || true

ensure_role_with_inline_policy() {
    local role_name="$1" trust_file="$2" policy_name="$3" policy_file="$4"
    if aws iam get-role --role-name "${role_name}" >/dev/null 2>&1; then
        aws iam update-assume-role-policy --role-name "${role_name}" --policy-document "file://${trust_file}"
    else
        aws iam create-role --role-name "${role_name}" --assume-role-policy-document "file://${trust_file}" >/dev/null
    fi
    aws iam put-role-policy --role-name "${role_name}" --policy-name "${policy_name}" --policy-document "file://${policy_file}"
    echo "  Configured role: ${role_name}"
}

echo "=== Configuring EMR Batch & Streaming Execution Roles ==="
ensure_role_with_inline_policy "${BATCH_ROLE}" "${TMP_DIR}/emr_trust.json" "wiki-obs-emr-execution-policy" "${TMP_DIR}/batch_exec_policy.json"
ensure_role_with_inline_policy "${STREAM_ROLE}" "${TMP_DIR}/emr_trust.json" "wiki-obs-emr-stream-execution-policy" "${TMP_DIR}/stream_exec_policy.json"

echo "=== Updating EC2 Coordinator Role (${COMPUTE_ROLE}) ==="
aws iam put-role-policy --role-name "${COMPUTE_ROLE}" --policy-name "wiki-obs-compute-coordinator-policy" --policy-document "file://${TMP_DIR}/compute_coordinator_policy.json"
echo "  Configured role: ${COMPUTE_ROLE}"

echo "=== Updating IAM Dev User (${DEV_USER}) via Customer Managed Policy ==="
DEV_POLICY_NAME="wiki-obs-dev-emr-cloud-prereqs"
DEV_POLICY_ARN="arn:aws:iam::${ACCOUNT_ID}:policy/${DEV_POLICY_NAME}"
if aws iam get-policy --policy-arn "${DEV_POLICY_ARN}" >/dev/null 2>&1; then
    oldest_ver=$(aws iam list-policy-versions --policy-arn "${DEV_POLICY_ARN}" \
        --query 'Versions[?!IsDefaultVersion].VersionId | [-1]' --output text 2>/dev/null || true)
    ver_count=$(aws iam list-policy-versions --policy-arn "${DEV_POLICY_ARN}" \
        --query 'length(Versions)' --output text 2>/dev/null || echo 1)
    if [[ "${ver_count}" -ge 5 && -n "${oldest_ver}" && "${oldest_ver}" != "None" ]]; then
        aws iam delete-policy-version --policy-arn "${DEV_POLICY_ARN}" --version-id "${oldest_ver}"
    fi
    aws iam create-policy-version --policy-arn "${DEV_POLICY_ARN}" --policy-document "file://${TMP_DIR}/dev_policy.json" --set-as-default >/dev/null
else
    aws iam create-policy --policy-name "${DEV_POLICY_NAME}" --policy-document "file://${TMP_DIR}/dev_policy.json" >/dev/null
fi
aws iam attach-user-policy --user-name "${DEV_USER}" --policy-arn "${DEV_POLICY_ARN}"
echo "  Configured user: ${DEV_USER} (attached ${DEV_POLICY_NAME})"

echo "DONE: All IAM roles and user policies for account ${ACCOUNT_ID} (${REGION}) configured."
