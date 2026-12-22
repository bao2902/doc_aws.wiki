# AWS Data Engineering Study Guide (DEA-C01) — Re-Grouped

This guide re-organizes the material from `AWS_2.md` into four exam-aligned sections while keeping 100% of the original code, tables, and explanations intact (and cleaning up character-encoding artifacts).

---

## 1. Data Ingestion, Marketplace & Code Reuse

### AWS Data Exchange API data set

Here is a concrete example of **3A**—pulling third-party audience/preference signals from an **AWS Data Exchange** API data set and feeding them into a media recommendation analytics pipeline with minimal glue code.

#### 1. Prerequisites

* Subscribe to a third-party API product in **AWS Data Exchange** so the data set, revision, and asset IDs appear under your entitled data.
* Grant your ingestion role (e.g., AWS Lambda, ECS, or MWAA/Glue) permission to call `dataexchange:SendApiAsset` (and `s3:PutObject` if landing responses in your S3 lake).

#### 2. Calling the API Asset (Python / `boto3`)

For API-backed Data Exchange assets, AWS proxies your request through `send_api_asset` using your IAM credentials—no custom vendor API keys or bespoke SFTP/ETL connectors required:

```python
import json
import boto3

dx = boto3.client("dataexchange", region_name="us-east-1")
s3 = boto3.client("s3", region_name="us-east-1")

response = dx.send_api_asset(
    DataSetId="8d494cba5e4720e5f6072e280daf70a8",
    RevisionId="b655d5be3da04fcbdca21a5a2932d789",
    AssetId="8550cfab16b444a794402f2c3f11eae1",
    Method="POST",
    Path="/v1/audience-affinity",
    QueryStringParameters={"region": "US"},
    Body=json.dumps({"cohort_ids": ["sci-fi-bingers", "doc-fans"]}),
)

# Land the JSON payload straight into your raw S3 analytics zone
s3.put_object(
    Bucket="media-recs-raw-lake",
    Key="third_party/data_exchange/dt=2026-12-22/affinity.json",
    Body=response["Body"].encode("utf-8"),
)
```

#### 3. Equivalent AWS CLI Call

You can test the exact same integration from the command line:

```bash
aws dataexchange send-api-asset \
  --data-set-id 8d494cba5e4720e5f6072e280daf70a8 \
  --revision-id b655d5be3da04fcbdca21a5a2932d789 \
  --asset-id 8550cfab16b444a794402f2c3f11eae1 \
  --method POST \
  --path "/v1/audience-affinity" \
  --query-string-parameters "region=US" \
  --body '{"cohort_ids":["sci-fi-bingers","doc-fans"]}'
```

#### 4. Joining Into the Recommendation Platform

Once `affinity.json` lands in `s3://media-recs-raw-lake/third_party/data_exchange/...`:

1. Catalog it with an **AWS Glue** table (or query directly in **Athena** / **Redshift Spectrum**).
2. Join `cohort_id` / `region` against your first-party watch-history features to enrich candidate ranking—while the provider handles dataset versioning and licensing inside Data Exchange.

---

### Amazon S3 event notification

Here is a concrete example of **10A**—configuring an **Amazon S3 event notification** on `s3:ObjectCreated:*` with a `.csv` suffix filter so an **AWS Lambda** function converts uploaded CSV files into **Apache Parquet**.

#### 1. Grant S3 Permission to Invoke Lambda (AWS CLI)

Before wiring the notification, give the S3 bucket permission to invoke your function (pinning `--source-account` prevents confused-deputy issues):

```bash
aws lambda add-permission \
  --function-name "csv-to-parquet-fn" \
  --statement-id "AllowS3CsvUploadInvoke" \
  --action "lambda:InvokeFunction" \
  --principal "s3.amazonaws.com" \
  --source-arn "arn:aws:s3:::company-data-lake" \
  --source-account "111122223333"
```

#### 2. Configure the `.csv` Event Notification (AWS CLI)

Target only `raw/` uploads ending in `.csv` so the converted Parquet output in `curated/` never retriggers the function:

```bash
aws s3api put-bucket-notification-configuration \
  --bucket "company-data-lake" \
  --notification-configuration '{
    "LambdaFunctionConfigurations": [
      {
        "Id": "ConvertCsvUploadsToParquet",
        "LambdaFunctionArn": "arn:aws:lambda:us-east-1:111122223333:function:csv-to-parquet-fn",
        "Events": ["s3:ObjectCreated:*"],
        "Filter": {
          "Key": {
            "FilterRules": [
              {"Name": "prefix", "Value": "raw/"},
              {"Name": "suffix", "Value": ".csv"}
            ]
          }
        }
      }
    ]
  }'
```

#### 3. Lambda Handler (Python)

Reads the uploaded CSV from `/tmp` (or streamed via `boto3`), writes Parquet to the `curated/` prefix, and keeps the input/output prefixes separated:

```python
import os
import urllib.parse
import boto3
import pandas as pd

s3 = boto3.client("s3")


def lambda_handler(event, context):
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])

        if not key.lower().endswith(".csv"):
            continue

        local_csv = "/tmp/input.csv"
        local_parquet = "/tmp/output.parquet"

        s3.download_file(bucket, key, local_csv)
        df = pd.read_csv(local_csv)
        df.to_parquet(local_parquet, index=False)

        out_key = key.replace("raw/", "curated/", 1)
        out_key = os.path.splitext(out_key)[0] + ".parquet"

        s3.upload_file(local_parquet, bucket, out_key)

    return {"status": "ok"}
```

#### Exam & Production Caveats

* **Memory & `/tmp` limits:** Lambda works well for small-to-moderate CSVs; for multi-GB files or heavy schemas, hand off to AWS Glue or ECS/Batch.
* **Async retries:** S3 invokes Lambda asynchronously—configure a DLQ or SQS destination on the function so failed conversions aren't silently dropped after retries.

---

### AWS Lambda layer

Here is a concrete example of **5B**—packaging a shared Python data-formatting module into an **AWS Lambda layer** and attaching it to multiple ingestion/ETL Lambda functions.

#### 1. Layer Folder Structure

For Python runtimes, Lambda extracts layers under `/opt`, so put shared code under `python/` (for example, `python/formatter.py`):

```text
formatting-layer/
└── python/
    └── formatter.py
```

#### 2. Shared Formatting Script (`python/formatter.py`)

```python
from datetime import datetime, timezone


def normalize_event(record: dict) -> dict:
    """Standardize timestamps and currency codes across ingestion Lambdas."""
    raw_ts = record.get("timestamp")
    dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    return {
        "event_id": str(record["event_id"]).strip(),
        "event_ts_utc": dt.isoformat(),
        "currency": str(record.get("currency", "USD")).upper(),
        "amount": round(float(record["amount"]), 2),
    }
```

#### 3. Build, Publish, and Attach (AWS CLI)

```bash
# 1. Zip the layer directory
zip -r formatting-layer.zip python/

# 2. Publish a new immutable Lambda layer version
aws lambda publish-layer-version \
  --layer-name data-formatting-layer \
  --description "Shared event normalization helpers" \
  --zip-file fileb://formatting-layer.zip \
  --compatible-runtimes python3.12 python3.13

# 3. Attach the layer version to multiple Lambda functions
for fn in ingest-clickstream-fn ingest-billing-fn ingest-mobile-fn; do
  aws lambda update-function-configuration \
    --function-name "$fn" \
    --layers "arn:aws:lambda:us-east-1:111122223333:layer:data-formatting-layer:1"
done
```

#### 4. Using the Layer Inside a Lambda Function

Because `/opt/python` is automatically on Python's `sys.path`, each function just imports the module directly:

```python
from formatter import normalize_event


def lambda_handler(event, context):
    formatted = [normalize_event(item) for item in event.get("records", [])]
    return {"formatted_count": len(formatted), "sample": formatted[:1]}
```

#### Exam & Real-World Caveat

* **Exam answer:** Lambda layers are the right construct for centralizing shared helper code across functions.
* **Production reality:** Layer versions are immutable, so publishing version `2` still requires updating the functions' layer ARN—ideally via IaC (CloudFormation, Terraform, CDK) or CI/CD rather than manual loops.

---

## 2. ETL Orchestration & Cost Optimization

### AWS Glue workflow

Here is a concrete example of **6B**—an **AWS Glue workflow** that crawls a Microsoft SQL Server table, transforms the extracted records, and lands the output in Amazon S3.

#### 1. Workflow Graph

```text
[Schedule Trigger: Daily 02:00 UTC]
              │
              ▼
   [Crawler: mssql-orders-crawler]
              │  (CRAWLER_SUCCEEDED)
              ▼
   [ETL Job: mssql-to-s3-orders-etl]
              │  (JOB_SUCCEEDED)
              ▼
   [Crawler: s3-orders-parquet-crawler]
```

#### 2. Prerequisites

* An **AWS Glue JDBC connection** (`mssql-vpc-conn`) pointing to your Microsoft SQL Server endpoint, credentials (often via Secrets Manager), and VPC subnets/security group.
* An IAM role for Glue with permissions for the JDBC connection, Glue Data Catalog, S3 read/write, and CloudWatch Logs.

#### 3. Create & Wire the Workflow (AWS CLI)

```bash
# 1. Create the Glue workflow
aws glue create-workflow \
  --name "mssql-to-s3-orders-workflow" \
  --description "Crawl SQL Server orders, transform with Glue ETL, and write to S3"

# 2. Create a scheduled trigger to start the crawler
aws glue create-trigger \
  --name "mssql-orders-start-trigger" \
  --workflow-name "mssql-to-s3-orders-workflow" \
  --type SCHEDULED \
  --schedule "cron(0 2 * * ? *)" \
  --actions '[{"CrawlerName": "mssql-orders-crawler"}]' \
  --start-on-creation

# 3. Create a conditional trigger to run the ETL job after the crawler succeeds
aws glue create-trigger \
  --name "mssql-orders-etl-trigger" \
  --workflow-name "mssql-to-s3-orders-workflow" \
  --type CONDITIONAL \
  --predicate '{
    "Logical": "AND",
    "Conditions": [{
      "LogicalOperator": "EQUALS",
      "CrawlerName": "mssql-orders-crawler",
      "CrawlState": "SUCCEEDED"
    }]
  }' \
  --actions '[{"JobName": "mssql-to-s3-orders-etl"}]' \
  --start-on-creation
```

#### 4. Glue ETL Job Sketch (PySpark)

Reads the cataloged SQL Server table using the Glue connection, normalizes columns, and writes partitioned Parquet to S3:

```python
import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session

# Read cataloged SQL Server table via Glue connection
dyf = glue_context.create_dynamic_frame.from_catalog(
    database="mssql_raw_db",
    table_name="dbo_orders",
    connection_options={"useConnectionProperties": "true"},
    transformation_ctx="read_mssql_orders",
)

df = dyf.toDF().dropDuplicates(["order_id"])

# Write curated Parquet files to S3
(
    df.write.mode("overwrite")
    .partitionBy("order_date")
    .parquet("s3://company-analytics-lake/curated/orders/")
)
```

#### Exam & Real-World Caveat

* **Exam fit:** Glue workflows keep crawling, triggering, and ETL orchestration inside one native construct with no idle Airflow cluster costs.
* **Production note:** For huge SQL Server tables, full JDBC crawls/reads can stress the source DB—pair the job with bookmarks, predicate pushdown, or CDC/replication if latency or source load becomes tight.

---

### AWS Glue Flex Job

Here is a concrete example of **9A**—configuring a daily **AWS Glue** Spark ETL job to use the **FLEX** execution class so it trades strict start/finish timing for lower DPU-hour costs.

#### 1. Create a Flex Job (AWS CLI)

Set `--execution-class FLEX` on `create-job` so every scheduled run defaults to Flex capacity, and give it enough `--timeout` headroom for queuing/retries:

```bash
aws glue create-job \
  --name "daily-ledger-rollup-flex" \
  --role "arn:aws:iam::111122223333:role/GlueETLRole" \
  --glue-version "4.0" \
  --execution-class "FLEX" \
  --worker-type "G.1X" \
  --number-of-workers 10 \
  --max-retries 2 \
  --timeout 240 \
  --default-arguments '{"--enable-auto-scaling": "true", "--job-bookmark-option": "job-bookmark-enable"}' \
  --command '{"Name": "glueetl", "ScriptLocation": "s3://company-glue-scripts/daily_ledger_rollup.py", "PythonVersion": "3"}'
```

#### 2. Trigger a One-Off Run With Flex (or Override)

You can also specify `--execution-class FLEX` on a single run via `start-job-run`:

```bash
aws glue start-job-run \
  --job-name "daily-ledger-rollup-flex" \
  --execution-class "FLEX" \
  --timeout 300
```

#### 3. Schedule It With a Generous Buffer

Pair the job with a daily schedule that has plenty of slack before any morning consumers expect the output (for example, `cron(0 0 * * ? *)` for a job that normally finishes in under an hour).

#### 4. Make the Spark Write Idempotent

Because Flex draws from spare capacity and can experience startup queues or worker reclamation/retries, avoid blind appends to unguarded prefixes:

```python
(
    curated_df.write.mode("overwrite")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("event_date")
    .parquet("s3://company-analytics-lake/curated/daily_ledger_rollup/")
)
```

#### Exam & Real-World Caveats

* **Supported scope:** Flex applies to Spark `glueetl` jobs (Glue 3.0+ with `G.1X`/`G.2X` workers)—not Python Shell, streaming, or Ray jobs.
* **Timeout & SLA tuning:** Set `--timeout` well above normal runtime so startup queuing doesn't cause false timeouts, and keep **STANDARD** for tight SLAs or short jobs where queue wait dominates runtime.

---

## 3. Querying & Serving

### Redshift Data API

Here is a concrete example of **7B**—executing a parameterized SQL query against **Amazon Redshift** from an application backend using the **Redshift Data API** (`redshift-data`), without managing JDBC drivers or persistent connection pools.

#### 1. IAM & Auth Setup

Your backend/Lambda role needs:

* `redshift-data:ExecuteStatement`, `redshift-data:DescribeStatement`, and `redshift-data:GetStatementResult`.
* Auth matching your target: either a **Secrets Manager** ARN (`SecretArn`) for cluster/workgroup credentials, or temporary IAM credential permissions (`redshift-serverless:GetCredentials` or `redshift:GetClusterCredentialsWithIAM`).

#### 2. Querying from Python (`boto3`)

The Data API is asynchronous: submit with `execute_statement`, wait for `FINISHED` (or `FAILED`/`ABORTED`), then fetch the cached result set (retained for 24 hours) via `get_statement_result`.

```python
import time
import boto3

client = boto3.client("redshift-data", region_name="us-east-1")

exec_resp = client.execute_statement(
    WorkgroupName="trading-analytics-wg",  # or ClusterIdentifier="trading-cluster"
    Database="finance_db",
    Sql="""
        SELECT symbol,
               COUNT(*) AS trade_count,
               SUM(notional_usd) AS volume_usd
        FROM market.trades
        WHERE trade_date = :trade_date
        GROUP BY symbol
        ORDER BY volume_usd DESC
        LIMIT 20
    """,
    Parameters=[{"name": "trade_date", "value": "2026-12-22"}],
)

stmt_id = exec_resp["Id"]

# Poll until terminal status
while True:
    desc = client.describe_statement(Id=stmt_id)
    status = desc["Status"]
    if status in ("FINISHED", "FAILED", "ABORTED"):
        break
    time.sleep(0.5)

if status != "FINISHED":
    raise RuntimeError(f"Query {stmt_id} ended with status={status}: {desc.get('Error')}")

# Fetch result rows (paginate with NextToken if TotalNumRows is large)
columns = [c["name"] for c in client.get_statement_result(Id=stmt_id)["ColumnMetadata"]]
rows = []
next_token = None

while True:
    kwargs = {"Id": stmt_id}
    if next_token:
        kwargs["NextToken"] = next_token
    page = client.get_statement_result(**kwargs)
    for record in page["Records"]:
        row = {}
        for col, field in zip(columns, record):
            if field.get("isNull"):
                row[col] = None
            else:
                row[col] = next(
                    (field[k] for k in ("stringValue", "longValue", "doubleValue", "booleanValue", "blobValue") if k in field),
                    None,
                )
        rows.append(row)
    next_token = page.get("NextToken")
    if not next_token:
        break
```

#### 3. Equivalent AWS CLI Check

```bash
STMT_ID=$(aws redshift-data execute-statement \
  --workgroup-name trading-analytics-wg \
  --database finance_db \
  --sql "SELECT symbol, SUM(notional_usd) AS volume_usd FROM market.trades WHERE trade_date = '2026-12-22' GROUP BY 1 LIMIT 5;" \
  --query "Id" --output text)

aws redshift-data describe-statement --id "$STMT_ID"
aws redshift-data get-statement-result --id "$STMT_ID"
```

#### Practical Notes

* For multi-statement transactions from a single call, use `batch_execute_statement` (and address sub-statements with `:2`, etc. in `get_statement_result`).
* If you want CSV instead of JSON records, set `ResultFormat="CSV"` on `execute_statement` and read with `get_statement_result_v2`.

---

### Tagged Amazon Athena workgroups

Here is a concrete example of **8B**—isolating Athena query execution, cost controls, and query history across two teams (**Finance** and **Marketing**) in the same AWS account using **tagged Amazon Athena workgroups** and **ABAC (tag-based) IAM policies**.

#### 1. Create Tagged Athena Workgroups (AWS CLI)

```bash
# Workgroup for Finance ad-hoc queries
aws athena create-work-group \
  --name "wg-finance-adhoc" \
  --description "Isolated query history and limits for Finance" \
  --tags Key=team,Value=finance Key=env,Value=prod \
  --configuration '{
    "ResultConfiguration": {
      "OutputLocation": "s3://company-athena-results-1111/finance/"
    },
    "EnforceWorkGroupConfiguration": true,
    "BytesScannedCutoffPerQuery": 53687091200
  }'

# Workgroup for Marketing ad-hoc queries
aws athena create-work-group \
  --name "wg-marketing-adhoc" \
  --description "Isolated query history and limits for Marketing" \
  --tags Key=team,Value=marketing Key=env,Value=prod \
  --configuration '{
    "ResultConfiguration": {
      "OutputLocation": "s3://company-athena-results-1111/marketing/"
    },
    "EnforceWorkGroupConfiguration": true,
    "BytesScannedCutoffPerQuery": 21474836480
  }'
```

#### 2. Tag-Based IAM Policy (Finance Analysts)

Attach this policy to the Finance analyst role so they can only run queries and view query history inside workgroups tagged `team=finance`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowFinanceTaggedWorkGroupAccess",
      "Effect": "Allow",
      "Action": [
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults",
        "athena:StopQueryExecution",
        "athena:ListQueryExecutions",
        "athena:GetWorkGroup"
      ],
      "Resource": "arn:aws:athena:us-east-1:111122223333:workgroup/*",
      "Condition": {
        "StringEquals": {
          "aws:ResourceTag/team": "finance"
        }
      }
    }
  ]
}
```

#### 3. Running a Query in That Workgroup

```bash
aws athena start-query-execution \
  --work-group "wg-finance-adhoc" \
  --query-string "SELECT currency, SUM(amount_usd) FROM finance_db.ledger GROUP BY 1;" \
  --query-execution-context Database=finance_db \
  --result-configuration OutputLocation=s3://company-athena-results-1111/finance/
```

#### What This Achieves (and What It Doesn't)

* **Isolated query history & settings:** Marketing analysts cannot list or inspect executions inside `wg-finance-adhoc`, and each workgroup enforces its own scan limit (`BytesScannedCutoffPerQuery`) and output prefix.
* **Important caveat:** Workgroups do **not** replace data-plane security—still pair them with IAM/Lake Formation/S3 prefix permissions so users cannot query unauthorized S3 data directly.

---

## 4. Data Governance, Mesh & Access Control

### Data Mesh

Here is a concrete example of **4B + 4E**—an AWS **data mesh** for a financial company where two domain teams (**Payments** and **Risk**) publish data products to **Amazon S3**, catalog and transform them with **AWS Glue**, govern access centrally with **AWS Lake Formation** (using LF-tags and cross-account sharing), and query them with **Amazon Athena**.

#### 1. Account & Domain Layout

* **Producer Account — Payments (`111122223333`):** Owns `s3://fin-mesh-payments-1111/ledger_events/` and Glue ETL jobs.
* **Governance / Catalog Hub (or Central LF-Tag Owner):** Defines taxonomy tags like `domain=payments`, `sensitivity=restricted`.
* **Consumer Account — Risk Analytics (`444455556666`):** Queries shared tables in **Athena** without copying S3 buckets.

#### 2. Tag-Based Governance in Lake Formation (CLI)

Instead of wiring one-off IAM/table grants per domain, tag the cataloged table and grant `SELECT` via **LF-tags** (including cross-account sharing through AWS RAM):

```bash
# 1. Create an LF-tag for the Payments domain
aws lakeformation create-lf-tag \
  --tag-key "domain" \
  --tag-values "payments" "risk"

# 2. Attach the tag to the Glue Data Catalog table
aws lakeformation add-lf-tags-to-resource \
  --resource '{"Table": {"DatabaseName": "payments_mesh", "Name": "ledger_events"}}' \
  --lf-tags '[{"TagKey": "domain", "TagValues": ["payments"]}]'

# 3. Grant Risk analysts SELECT access via LF-Tag policy
aws lakeformation grant-permissions \
  --principal '{"DataLakePrincipalIdentifier": "arn:aws:iam::666677778888:role/RiskAnalystRole"}' \
  --resource '{"LFTagPolicy": {"ResourceType": "TABLE", "Expression": [{"TagKey": "domain", "TagValues": ["payments"]}]}}' \
  --permissions '["SELECT"]'
```

#### 3. Domain ETL & Cataloging (AWS Glue)

A Glue ETL job writes partitioned Parquet data products to S3 and updates the Data Catalog:

```python
# Inside the Payments Glue ETL job
output_path = "s3://fin-mesh-payments-1111/curated/ledger_events/"

(
    curated_df.write.mode("overwrite")
    .partitionBy("event_date", "currency")
    .parquet(output_path)
)
```

#### 4. Self-Serve Analysis in Amazon Athena

In the consumer account, a Risk analyst runs SQL directly against the governed mesh table—Lake Formation enforces column/row/tag rules at query time:

```sql
SELECT
  currency,
  COUNT(*) AS txn_count,
  SUM(amount_usd) AS total_volume_usd
FROM payments_mesh.ledger_events
WHERE event_date >= DATE '2026-12-01'
GROUP BY currency
ORDER BY total_volume_usd DESC;
```

#### Why This Matches the Mesh Pattern

* **Decentralized ownership, centralized guardrails:** Each domain controls its own Glue pipelines and S3 prefixes, while Lake Formation enforces consistent access policies across accounts.
* **No data duplication:** Consumers query S3 in place with Athena instead of ETL-ing copies into separate warehouses.

---

### Row-Level Security

Here is a concrete walkthrough of **2B**—using **AWS Lake Formation** to enforce country-level row access on a shared S3 customer data hub (`s3://retail-customer-hub/customers/`).

#### 1. Sample Data in S3

Suppose `customers` is cataloged in AWS Glue Data Catalog (for example, Parquet files in S3) with a `country` column:

| `customer_id` | `full_name` | `country` | `lifetime_spend` |
| --- | --- | --- | --- |
| `101` | Alice Nguyen | `VN` | `420.00` |
| `102` | Liam Carter | `US` | `1180.50` |
| `103` | Hana Sato | `JP` | `790.00` |

#### 2. Data Filter / Row-Level Security Setup

In Lake Formation, you define a row-filter expression using PartiQL `WHERE`-clause syntax (such as `country = 'VN'`) and grant `SELECT` on that filter to the corresponding analyst role:

* **Analyst role for Vietnam (`AnalystVN`):** Row filter `country = 'VN'`
* **Analyst role for the US (`AnalystUS`):** Row filter `country = 'US'`
* **Analyst role for Japan (`AnalystJP`):** Row filter `country = 'JP'`

#### 3. CLI Example (RLS Policies)

AWS Lake Formation also supports reusable Row-Level Security (RLS) policies that can be attached to tables or Lake Formation tags instead of duplicating per-table filters:

```bash
# 1. Create a reusable RLS policy for Vietnam analysts
aws lakeformation create-rls-policy \
  --name "country-vn-only" \
  --filter-expression "country = 'VN'" \
  --attachment-columns '[{"Name": "country", "Type": "string"}]'

# 2. Attach the RLS policy to the customer table for the VN analyst role
aws lakeformation attach-rls-policy \
  --name "country-vn-only" \
  --resource '{"Table": {"DatabaseName": "retail_lake", "Name": "customers"}}' \
  --principal '{"DataLakePrincipalIdentifier": "arn:aws:iam::111122223333:role/AnalystVN"}'
```

#### 4. Query Behavior (e.g., Amazon Athena)

Both `AnalystVN` and `AnalystUS` run the exact same query:

```sql
SELECT customer_id, full_name, country, lifetime_spend
FROM retail_lake.customers;
```

* **`AnalystVN`** only receives row `101` (`VN`).
* **`AnalystUS`** only receives row `102` (`US`).
* No separate S3 copies, per-country Glue tables, or per-country Redshift views are needed.