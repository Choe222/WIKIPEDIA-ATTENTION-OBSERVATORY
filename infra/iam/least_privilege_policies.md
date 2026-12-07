# Production Security, IAM Least-Privilege & Serving Hardening Templates

This document provides auditable least-privilege policy templates and serving hardening steps required before exposing the observatory outside `localhost` or running scheduled cloud jobs.

## 1. IAM Least-Privilege Policy Templates

### 1.1 `wiki-obs-ingest-role` (Raw Ingestion Only)
Allows writing strictly to `raw/pageviews/*` and `manifests/ingestion/*` — zero access to Iceberg warehouse or IAM/Glue.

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
          "s3:prefix": ["raw/pageviews/*", "manifests/ingestion/*"]
        }
      }
    },
    {
      "Sid": "ReadWriteRawAndIngestManifests",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*/raw/pageviews/*",
        "arn:aws:s3:::wiki-obs-*/manifests/ingestion/*"
      ]
    }
  ]
}
```

### 1.2 `wiki-obs-emr-execution-role` (Distributed Spark Batch + Glue Catalog)
Read-only on `raw/pageviews/*` and `scripts/*`; read/write strictly inside `iceberg-warehouse-glue/*` and `emr-logs/*`; Glue scoped to `silver` and `gold` databases only.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadRawAndScripts",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*",
        "arn:aws:s3:::wiki-obs-*/raw/pageviews/*",
        "arn:aws:s3:::wiki-obs-*/scripts/*"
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
        "glue:DeleteTable"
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

### 1.3 `wiki-obs-loader-role` (ClickHouse Loader — Read-Only Lakehouse)
Strictly read-only access to Gold Iceberg objects, `manifests/gold/*`, and Glue `GetTable` on `gold/*`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadOnlyGoldWarehouse",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::wiki-obs-*",
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse*/gold/*",
        "arn:aws:s3:::wiki-obs-*/iceberg-warehouse*/manifests/gold/*"
      ]
    },
    {
      "Sid": "ReadOnlyGlueGold",
      "Effect": "Allow",
      "Action": ["glue:GetTable", "glue:GetDatabase"],
      "Resource": [
        "arn:aws:glue:ap-southeast-2:*:catalog",
        "arn:aws:glue:ap-southeast-2:*:database/gold",
        "arn:aws:glue:ap-southeast-2:*:table/gold/*"
      ]
    }
  ]
}
```

## 2. ClickHouse Serving Access Control Template

Before exposing the Dashboard beyond `127.0.0.1`:
1. Set strong passwords via environment/secrets (`CH_PASSWORD` for writer `wiki_obs`; separate read-only account `wiki_obs_ro` for Streamlit):
   ```sql
   CREATE USER IF NOT EXISTS wiki_obs_ro IDENTIFIED WITH sha256_password BY '<STRONG_SECRET>';
   GRANT SELECT ON wiki_obs.* TO wiki_obs_ro;
   ```
2. Run Streamlit with `CH_USER=wiki_obs_ro` and `CH_PASSWORD=<STRONG_SECRET>` behind a TLS-terminating reverse proxy (ALB / Nginx / Caddy) inside a private VPC subnet.
3. Separate persistent ClickHouse serving infrastructure (EBS gp3 with snapshots + backup/restore drill) from ephemeral Spot experiment compute (`infra/compute/`).
4. Configure AWS Budgets email/SNS alerts covering **total account spend** (S3 storage + API requests + data transfer + serving + EMR), since `scripts/run_distributed_emr.sh`'s ledger bounds EMR Serverless compute only.
