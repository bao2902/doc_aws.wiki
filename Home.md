# Governance

## Row-Level Security

Here is a concrete walkthrough of **2B**—using **AWS Lake Formation** to enforce country-level row access on a shared S3 customer data hub (`s3://retail-customer-hub/customers/`).

### 1. Sample Data in S3

Suppose `customers` is cataloged in AWS Glue Data Catalog (for example, Parquet files in S3) with a `country` column:

| `customer_id` | `full_name` | `country` | `lifetime_spend` |
| --- | --- | --- | --- |
| `101` | Alice Nguyen | `VN` | `420.00` |
| `102` | Liam Carter | `US` | `1180.50` |
| `103` | Hana Sato | `JP` | `790.00` |

### 2. Data Filter / Row-Level Security Setup

In Lake Formation, you define a row-filter expression using PartiQL `WHERE`-clause syntax (such as `country = 'VN'`) and grant `SELECT` on that filter to the corresponding analyst role:

* **Analyst role for Vietnam (`AnalystVN`):** Row filter `country = 'VN'`
* **Analyst role for the US (`AnalystUS`):** Row filter `country = 'US'`
* **Analyst role for Japan (`AnalystJP`):** Row filter `country = 'JP'`

### 3. CLI Example (RLS Policies)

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

### 4. Query Behavior (e.g., Amazon Athena)

Both `AnalystVN` and `AnalystUS` run the exact same query:

```sql
SELECT customer_id, full_name, country, lifetime_spend
FROM retail_lake.customers;

```

* **`AnalystVN`** only receives row `101` (`VN`).
* **`AnalystUS`** only receives row `102` (`US`).
* No separate S3 copies, per-country Glue tables, or per-country Redshift views are needed.