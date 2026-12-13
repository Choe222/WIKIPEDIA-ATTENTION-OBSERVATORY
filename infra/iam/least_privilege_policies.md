# Production Security, IAM Least-Privilege & Serving Hardening Templates

This document provides auditable least-privilege IAM policy templates and verifiable serving authentication/TLS configuration required before exposing the observatory outside `localhost` or running scheduled cloud jobs.

## 1. IAM Least-Privilege Policy Templates

### 1.1 `wiki-obs-ingest-role` (Raw Ingestion Only)
Allows writing strictly to `raw/originals/*`, `raw/pageviews/*` and `manifests/ingestion/*` — zero access to Iceberg warehouse or IAM/Glue.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucketRawAndManifestPrefixes",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::wiki-obs-*",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw/originals/*", "raw/pageviews/*", "manifests/ingestion/*"]
        }
      }
    },
    {
      "Sid": "ReadWriteRawAndIngestManifests",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/raw/originals/*",
        "arn:aws:s3:::wiki-obs-*/raw/pageviews/*",
        "arn:aws:s3:::wiki-obs-*/manifests/ingestion/*"
      ]
    }
  ]
}
```

### 1.2 `wiki-obs-emr-execution-role` (Distributed Spark Batch + Glue Catalog)
Read-only on `raw/pageviews/*` and `jobs/*` (matching `scripts/run_distributed_emr.sh` and `scripts/hourly_orchestrator.py`); read/write strictly inside `iceberg-warehouse-glue/*` (including `locks/*` and `manifests/*`) and `emr-logs/*`; scoped `s3:ListBucket` in a dedicated statement; Glue scoped to `silver` and `gold` databases only.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucketEmrScopedPrefixes",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::wiki-obs-*",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw/pageviews/*",
            "jobs/*",
            "iceberg-warehouse-glue/*",
            "emr-logs/*",
            "locks/*",
            "manifests/*"
          ]
        }
      }
    },
    {
      "Sid": "ReadRawAndJobs",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/raw/pageviews/*",
        "arn:aws:s3:::wiki-obs-*/jobs/*"
      ]
    },
    {
      "Sid": "ReadWriteGlueWarehouseAndLogs",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse-glue/*",
        "arn:aws:s3:::wiki-obs-*/emr-logs/*"
      ]
    },
    {
      "Sid": "GlueCatalogScopedDatabases",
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
        "arn:aws:glue:ap-southeast-2:*:catalog",
        "arn:aws:glue:ap-southeast-2:*:database/silver",
        "arn:aws:glue:ap-southeast-2:*:database/gold",
        "arn:aws:glue:ap-southeast-2:*:table/silver/*",
        "arn:aws:glue:ap-southeast-2:*:table/gold/*"
      ]
    }
  ]
}
```

### 1.3 `wiki-obs-loader-role` (ClickHouse Loader — Read-Only Lakehouse + Narrow Active Pin Write)
Strictly read-only access to Gold Iceberg objects and `manifests/gold/*`, scoped `s3:ListBucket` in a dedicated statement, narrow `s3:PutObject` strictly on `iceberg-warehouse*/manifests/serving/active_pins.json` (so `load_clickhouse.py` can publish active serving pin metadata for `iceberg_maintenance.py`), and read-only Glue catalog permissions on `gold/*`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucketLoaderScopedPrefixes",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::wiki-obs-*",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "iceberg-warehouse*/gold/*",
            "iceberg-warehouse*/manifests/gold/*",
            "iceberg-warehouse*/manifests/serving/*"
          ]
        }
      }
    },
    {
      "Sid": "ReadOnlyGoldWarehouse",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse*/gold/*",
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse*/manifests/gold/*"
      ]
    },
    {
      "Sid": "WriteServingActivePinsOnly",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse*/manifests/serving/active_pins.json"
      ]
    },
    {
      "Sid": "ReadOnlyGlueGold",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:ap-southeast-2:*:catalog",
        "arn:aws:glue:ap-southeast-2:*:database/gold",
        "arn:aws:glue:ap-southeast-2:*:table/gold/*"
      ]
    }
  ]
}
```

### 1.4 `wiki-obs-emr-stream-execution-role` (Distributed Spark Streaming + Checkpoints + Glue `streaming`)
Separate execution role for the EMR Serverless streaming application: read-only on `jobs/*` (including pinned Kafka JARs under `jobs/jars/*`), read/write strictly on `checkpoints/stream_pageviews/*`, `iceberg-warehouse-glue/streaming/*`, `manifests/stream/*`, and `emr-logs/*`, plus Glue access scoped solely to `streaming` (never `silver` or `gold`).

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucketStreamScopedPrefixes",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::wiki-obs-*",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "jobs/*",
            "checkpoints/stream_pageviews/*",
            "iceberg-warehouse-glue/*",
            "manifests/stream/*",
            "emr-logs/*"
          ]
        }
      }
    },
    {
      "Sid": "ReadStreamJobsAndJars",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::wiki-obs-*/jobs/*"]
    },
    {
      "Sid": "ReadWriteStreamCheckpointsWarehouseAndLogs",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/checkpoints/stream_pageviews/*",
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse-glue/streaming/*",
        "arn:aws:s3:::wiki-obs-*/manifests/stream/*",
        "arn:aws:s3:::wiki-obs-*/emr-logs/*"
      ]
    },
    {
      "Sid": "GlueCatalogStreamingDatabaseOnly",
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
        "arn:aws:glue:ap-southeast-2:*:catalog",
        "arn:aws:glue:ap-southeast-2:*:database/streaming",
        "arn:aws:glue:ap-southeast-2:*:table/streaming/*"
      ]
    }
  ]
}
```

### 1.5 `wiki-obs-coordinator-role` (Submit / Poll / Cancel / PassRole / Watchdog Schedule)
Granted to the single coordinator controlling batch and streaming sessions: can submit/poll/cancel EMR Serverless jobs, `iam:PassRole` strictly to `wiki-obs-emr-execution-role` and `wiki-obs-emr-stream-execution-role`, manage S3 locks/journals/artifacts, and manage EventBridge Scheduler one-shot watchdog schedules (`wiki-obs-stream-wd-*`) passing strictly `wiki-obs-*-watchdog-scheduler-role`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CoordinatorEmrJobControl",
      "Effect": "Allow",
      "Action": [
        "emr-serverless:GetApplication",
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
      "Sid": "CoordinatorScopedPassRole",
      "Effect": "Allow",
      "Action": ["iam:PassRole"],
      "Resource": [
        "arn:aws:iam::*:role/wiki-obs-emr-execution-role",
        "arn:aws:iam::*:role/wiki-obs-emr-stream-execution-role",
        "arn:aws:iam::*:role/wiki-obs-*-watchdog-scheduler-role"
      ]
    },
    {
      "Sid": "CoordinatorWatchdogSchedules",
      "Effect": "Allow",
      "Action": [
        "scheduler:CreateSchedule",
        "scheduler:DeleteSchedule",
        "scheduler:GetSchedule"
      ],
      "Resource": "arn:aws:scheduler:ap-southeast-2:*:schedule/default/wiki-obs-stream-wd-*"
    }
  ]
}
```

### 1.6 Network & AWS API Dependency Matrix (EMR Serverless Streaming VPC)
An S3 Gateway VPC Endpoint alone only covers S3 data/checkpoint/artifact traffic. Every required dependency route must be verified at preflight:

| Dependency | Endpoint / Protocol | Required Route |
|---|---|---|
| S3 raw, Iceberg warehouse, jars, checkpoints | `com.amazonaws.<region>.s3` (TCP 443) | S3 Gateway VPC Endpoint (`enable_s3_gateway_endpoint = true`) or NAT egress |
| AWS Glue Data Catalog | `glue.<region>.amazonaws.com` (TCP 443) | VPC Interface Endpoint (`com.amazonaws.<region>.glue`) or NAT egress |
| AWS STS (role credentials) | `sts.<region>.amazonaws.com` (TCP 443) | VPC Interface Endpoint (`com.amazonaws.<region>.sts`) or NAT egress |
| CloudWatch Logs / EMR job logs | `logs.<region>.amazonaws.com` + S3 | VPC Interface Endpoint (`com.amazonaws.<region>.logs`) or NAT egress |
| Self-managed Kafka broker on EC2 | `<KAFKA_PRIVATE_IP>:19092` (TCP 19092) | Private VPC subnet + SG rule `kafka_from_stream` / `stream_kafka` (never `0.0.0.0/0`) |

## 2. ClickHouse Serving Access Control & TLS Configuration

Before exposing the Dashboard beyond `127.0.0.1`:
1. Provision the least-privilege read-only ClickHouse account from the versioned SQL template `serving/clickhouse/init_ro_user.sql.template` (creating `wiki_obs_ro` with `GRANT SELECT ON wiki_obs.*` and `readonly = 1`, replacing `__REPLACE_WITH_STRONG_PASSWORD__` via AWS Secrets Manager / SSM Parameter Store):
   ```bash
   sed "s/__REPLACE_WITH_STRONG_PASSWORD__/${CH_RO_PASSWORD}/g" \
     serving/clickhouse/init_ro_user.sql.template | clickhouse-client --multiquery
   ```
2. Configure Streamlit with dedicated read-only credentials and verified TLS transport:
   - `CH_USER=wiki_obs_ro`
   - `CH_PASSWORD=<STRONG_SECRET>`
   - `CH_SECURE=true` (with `CH_PORT=8443` against ClickHouse HTTPS TLS or an internal TLS-terminating ALB/Nginx/Caddy reverse proxy inside a private VPC subnet)
   - Keep writer credentials (`CH_USER=wiki_obs`) isolated exclusively to the batch loader (`serving/load_clickhouse.py`).
3. Separate persistent ClickHouse serving infrastructure (dedicated persistent EBS `gp3` volume + scheduled EBS snapshots, documented in `infra/runbooks/serving_durability_and_recovery.md`) from ephemeral Spot experiment compute (`infra/compute/main.tf`).
4. Configure AWS Budgets email/SNS alerts covering **total account spend** (S3 storage + API requests + data transfer + serving + EMR), since `scripts/cost_ledger.py` and `scripts/run_distributed_emr.sh` bound EMR Serverless compute only.
