# NammaMart ETL and ELT Pipeline Assignment

## Executive Summary

The purpose of this assignment is to build ETL and ELT data pipelines for NammaMart. The ETL pipeline extracts, validates, transforms and then loads to analytical tables. The ELT pipeline extracts data into a raw table and then transforms into staging and reporting marts.



The assignment evaluates data quality, incremental processing, reconciliation, pipeline monitoring, data governance and suitability of each report  for business reporting.





# Business Context and Source Data

The source data includes orders, payments, store, customer, products. The data covers till Sept 2026 and increment file with new orders and corrections.





|**Dataset**|**Base rows**|
|-|-|
|Orders|2,412|
|Payments|2,228|
|Customers|405|
|Products|152|
|Stores|15|
|**Total base rows**|**5,212**|
|Increment feed|160|
|**Base plus increment**|**5,372**|







Buisness Rules:

* Validate ordered amount against shared calculation  (order\_amount = quantity × unit\_price × (1 − discount\_pct / 100), rounded to 2 decimals.



* Validate records for valid delivery status (`DELIVERED`, `CANCELLED`, and `RETURNED` )
* Only delivered orders to include in delivered reviews 
* Support for valid payment modes (UPI, Card, Cash on Delivery, and Wallet )
* Require valid delivery minutes 
* Validate for successful payment matches 
* Process 150 new orders and 10 corrections from incremental file 
* Use Sept as main reporting period ,



# Pipeline Architecture and Implementation 

## ETL Pipeline 

DAG: `nammamart\_etl\_reetu.py` 



Rows extracted 5,212

Rows loaded 2,316

Rows quarantined 121



|Check|Rows checked|Rows failed|Status|
|-|-|-|-|
|Required order fields|2,316|0|PASS|
|Duplicate order ID|2,316|0|PASS|
|Valid order amount and status|2,316|0|PASS|
|Future order timestamp|2,316|0|PASS|
|Payment amount mismatch|2,316|13|FAIL|
|Dimension reference integrity|2,316|119|FAIL|

**Payment reconciliation:** 13 records were flagged because successful payment totals did not match order amounts 

**Dimension reference integrity:** 119 missing-reference failures were recorded. The inspected breakdown was 28 missing customer references, 86 missing product references, and 5 missing store references. 

**Quarantine:** 121 rows were quarantined in the recorded audit. 



**Quarantine:** 121 rows were quarantined in the recorded audit.These should not be assumed to correspond one-to-one with DQ failures. 



## ELT Pipeline

DAG: `nammamart\_elt\_reetu.py` 

Rows extracted 5,372  
Rows loaded 5,372  
Rows quarantined 80



|**Check**|**Rows checked**|**Rows failed**|**Status**|
|-|-|-|-|
|Order required fields|2,550|24|FAIL|
|Raw order ID uniqueness|2,572|22|FAIL|
|Order business rules|2,550|19|FAIL|
|Order amount accuracy|2,550|15|FAIL|
|Order reference consistency|2,550|32|FAIL|
|Order date timeliness|2,412|7|FAIL|



These values belong to the previously inspected ELT audit record. The latest rerun status and counts were not independently verified during this review.

### Data quality results



### Analytical marts

The following marts were populated in the previously inspected  
warehouse:

* `mart\_daily\_store\_kpis`   463 rows
* `mart\_category\_margin`   6 rows
* `mart\_delivery\_sla`  15 rows
* `mart\_payment\_reconciliation`  345 rows
* `mart\_top\_customers`  10 rows

## Incremental Loading and Idempotency 

The inspected ELT implementation checks the raw ingestion log for a previously loaded increment filename before appending it. The order merge matches on `order\_id` and updates matched records or inserts unmatched records.      	





|**Metric**|**Count**|
|-|-|
|Records in October increment file|160|
|IDs already present in base `orders.csv`|10|
|IDs new relative to base file|150|



## Part 0 — Data Issues Log

|Issue|Evidence observed|Impact|Treatment / recommended action|
|-|-|-|-|
|Missing dimension references|ETL DQ recorded 119 reference-integrity failures: 28 customer, 86 product, and 5 store references.|Records may not join reliably to dimensions or may be excluded from trusted reporting.|Correct source/master data; quarantine or exclude invalid references from curated facts and rerun validation.|
|Payment/order amount mismatch|ETL DQ recorded 13 payment amount mismatches.|Finance reconciliation and reported revenue may be incorrect if unmatched payments are treated as settled.|Flag mismatches, retain reconciliation reasons, and exclude unresolved mismatches from reconciled totals until reviewed.|
|Required order fields|ELT DQ reported 24 failures.|Incomplete orders may not be suitable for analysis.|Validate required fields and quarantine invalid records with a failure reason.|
|Duplicate order IDs|ELT DQ reported 22 raw uniqueness failures; no duplicate `order\\\_id` groups were found in the inspected current staging query.|Duplicate inputs can inflate counts unless deduplicated or merged by business key.|Deduplicate/merge on `order\\\_id` while retaining raw records for traceability.|
|Business-rule violations|ELT DQ reported 19 failures.|Invalid statuses or order values can distort reporting.|Apply explicit status, quantity, amount, and delivery rules; quarantine invalid rows.|
|Order amount accuracy|ELT DQ reported 15 failures.|Incorrect amounts can affect revenue and margin.|Recalculate `quantity × unit\\\_price × (1 − discount\\\_pct / 100)`, rounded to two decimals, and compare with the source amount.|
|Order reference consistency|ELT DQ reported 32 failures.|Broken customer/product/store references reduce trust in analytical results.|Validate references and correct or quarantine failures.|
|Order timeliness|ELT DQ reported 7 warning-severity failures.|Stale records can affect freshness and reporting windows.|Define a freshness threshold and alert when exceeded.|
|Audit status mismatch|Recent Airflow runs showed success while older `pipeline\\\_runs` rows retained `DagRunState.RUNNING`.|Audit reporting can misrepresent actual DAG outcomes.|Record terminal task/DAG state and validate audit status against Airflow history.|
|Audit count semantics|ELT audit code sets `rows\\\_extracted` and `rows\\\_loaded` to the sum of counts across five raw tables.|Audit figures are not directly comparable to order-only table counts.|Record per-task counts separately and document metric definitions.|
|Quarantine totals|ELT quarantine table had 1,120 rows overall; the latest successful audit recorded 80 for that run.|Lifetime totals can be confused with per-run counts.|Report per-run counts using `quarantine\\\_run\\\_id` and reconcile with the quarantine task output.|



## Part C — Business Questions and Query Evidence

TPart C — Business Questions and Query Evidence

The six questions below are taken from the assignment brief. SQL is provided for both pipeline outputs. Query results should be copied from the corresponding DuckDB databases after execution; only results already verified during the pipeline review are stated as facts. The ETL database is `nammamart.duckdb`; the ELT database is `warehouse\\\_reetu.duckdb`.

### C1. Daily net revenue by zone and by store (delivered orders only, after discount)

**ETL SQL**

```sql
SELECT order\\\_date, zone, store\\\_id, store\\\_name,
       SUM(net\\\_revenue) AS daily\\\_net\\\_revenue,
       COUNT(\\\*) AS delivered\\\_orders
FROM etl\\\_fact\\\_orders
WHERE order\\\_status = 'DELIVERED'
  AND order\\\_date >= DATE '2026-09-01'
  AND order\\\_date < DATE '2026-10-01'
GROUP BY order\\\_date, zone, store\\\_id, store\\\_name
ORDER BY order\\\_date, zone, store\\\_id;
```

**ELT SQL**

```sql
SELECT CAST(order\\\_ts AS DATE) AS order\\\_date,
       zone, store\\\_id, store\\\_name,
       SUM(order\\\_amount) AS daily\\\_net\\\_revenue,
       COUNT(\\\*) AS delivered\\\_orders
FROM stg\\\_orders\\\_current
WHERE order\\\_status = 'DELIVERED'
  AND dq\\\_status = 'PASS'
  AND CAST(order\\\_ts AS DATE) >= DATE '2026-09-01'
  AND CAST(order\\\_ts AS DATE) < DATE '2026-10-01'
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3;
```

**Result/evidence:** ELT lineage was verified for 29 September 2026, store S09 (NammaMart Indiranagar), East zone: 8 delivered orders and ₹4,510.15 net revenue. The eight contributing order IDs and source CSV line numbers are documented in the lineage section below. Full result sets should be captured from the query output.

### C2. Revenue and gross margin by product category (margin = revenue − quantity × cost\_price)

**ETL SQL**

```sql
SELECT p.category,
       SUM(f.net\\\_revenue) AS revenue,
       SUM(f.net\\\_revenue - f.quantity \\\* p.cost\\\_price) AS gross\\\_margin
FROM etl\\\_fact\\\_orders f
JOIN etl\\\_dim\\\_product p ON p.product\\\_id = f.product\\\_id
WHERE f.order\\\_status = 'DELIVERED'
  AND f.order\\\_date >= DATE '2026-09-01'
  AND f.order\\\_date < DATE '2026-10-01'
GROUP BY p.category
ORDER BY revenue DESC;
```

**ELT SQL**

```sql
SELECT p.category,
       SUM(o.order\\\_amount) AS revenue,
       SUM(o.order\\\_amount - o.quantity \\\* p.cost\\\_price) AS gross\\\_margin
FROM stg\\\_orders\\\_current o
JOIN stg\\\_products p ON p.product\\\_id = o.product\\\_id
WHERE o.order\\\_status = 'DELIVERED'
  AND o.dq\\\_status = 'PASS'
  AND p.dq\\\_status = 'PASS'
  AND CAST(o.order\\\_ts AS DATE) >= DATE '2026-09-01'
  AND CAST(o.order\\\_ts AS DATE) < DATE '2026-10-01'
GROUP BY p.category
ORDER BY revenue DESC;
```

**Result/evidence:** `etl\\\_category\\\_margin` and `mart\\\_category\\\_margin` are the implemented outputs. The ELT `mart\\\_category\\\_margin` table was previously inspected and contained 6 rows; paste the full query output here after running the SQL above.

### C3. Average delivery time per store, and the percentage of delivered orders within 15 minutes

**ETL SQL**

```sql
SELECT store\\\_id, store\\\_name,
       AVG(delivery\\\_minutes) AS avg\\\_delivery\\\_minutes,
       100.0 \\\* SUM(CASE WHEN delivery\\\_minutes <= 15 THEN 1 ELSE 0 END)
             / NULLIF(COUNT(\\\*), 0) AS pct\\\_within\\\_15\\\_min,
       COUNT(\\\*) AS delivered\\\_orders
FROM etl\\\_fact\\\_orders
WHERE order\\\_status = 'DELIVERED'
  AND delivery\\\_minutes IS NOT NULL
GROUP BY store\\\_id, store\\\_name
ORDER BY store\\\_id;
```

**ELT SQL**

```sql
SELECT store\\\_id, store\\\_name,
       AVG(delivery\\\_minutes) AS avg\\\_delivery\\\_minutes,
       100.0 \\\* SUM(CASE WHEN delivery\\\_minutes <= 15 THEN 1 ELSE 0 END)
             / NULLIF(COUNT(\\\*), 0) AS pct\\\_within\\\_15\\\_min,
       COUNT(\\\*) AS delivered\\\_orders
FROM stg\\\_orders\\\_current
WHERE order\\\_status = 'DELIVERED'
  AND dq\\\_status = 'PASS'
  AND delivery\\\_minutes IS NOT NULL
GROUP BY store\\\_id, store\\\_name
ORDER BY store\\\_id;
```

**Result/evidence:** The verified ELT lineage example for store S09 on 29 September had an average delivery time of 21.125 minutes across 8 delivered orders. Capture the full per-store results from both queries.

### C4. Revenue by payment mode, and the total amount that does not reconcile with the payment gateway

**ETL SQL**

```sql
SELECT payment\\\_mode,
       SUM(CASE WHEN order\\\_status = 'DELIVERED' THEN order\\\_amount ELSE 0 END)
           AS delivered\\\_order\\\_revenue
FROM etl\\\_fact\\\_orders
WHERE order\\\_date >= DATE '2026-09-01'
  AND order\\\_date < DATE '2026-10-01'
GROUP BY payment\\\_mode
ORDER BY payment\\\_mode;

SELECT COUNT(\\\*) AS mismatch\\\_records,
       SUM(ABS(difference)) AS total\\\_absolute\\\_mismatch\\\_amount
FROM etl\\\_payment\\\_reconciliation
WHERE reconciliation\\\_status = 'AMOUNT\\\_MISMATCH';
```

**ELT SQL**

```sql
SELECT payment\\\_mode,
       SUM(CASE WHEN order\\\_status = 'DELIVERED' THEN order\\\_amount ELSE 0 END)
           AS delivered\\\_order\\\_revenue
FROM stg\\\_orders\\\_current
WHERE dq\\\_status = 'PASS'
  AND CAST(order\\\_ts AS DATE) >= DATE '2026-09-01'
  AND CAST(order\\\_ts AS DATE) < DATE '2026-10-01'
GROUP BY payment\\\_mode
ORDER BY payment\\\_mode;

SELECT COUNT(\\\*) AS mismatch\\\_records,
       SUM(ABS(order\\\_amount - amount\\\_paid)) AS total\\\_absolute\\\_mismatch\\\_amount
FROM mart\\\_payment\\\_reconciliation
WHERE reconciliation\\\_status = 'AMOUNT\\\_MISMATCH';
```

**Verified DQ result:** ETL reported 13 payment amount mismatches among 2,316 checked rows. This is a mismatch-record count; the total monetary difference must be taken from the executed reconciliation query.

### C5. Top 10 customers by spend, with loyalty tier (no raw email or phone shown)

**ETL SQL**

```sql
SELECT customer\\\_id, full\\\_name, loyalty\\\_tier,
       SUM(net\\\_revenue) AS total\\\_spend,
       COUNT(\\\*) AS delivered\\\_orders
FROM etl\\\_fact\\\_orders
WHERE order\\\_status = 'DELIVERED'
GROUP BY customer\\\_id, full\\\_name, loyalty\\\_tier
ORDER BY total\\\_spend DESC
LIMIT 10;
```

**ELT SQL**

```sql
SELECT customer\\\_id, full\\\_name, loyalty\\\_tier,
       SUM(total\\\_spend) AS total\\\_spend,
       SUM(delivered\\\_orders) AS delivered\\\_orders
FROM mart\\\_top\\\_customers
GROUP BY customer\\\_id, full\\\_name, loyalty\\\_tier
ORDER BY total\\\_spend DESC
LIMIT 10;
```

**Result/evidence:** The ELT `mart\\\_top\\\_customers` table was previously inspected and contained 10 rows. Confirm the ETL output and verify that neither result includes raw email or phone. Note: if `mart\\\_top\\\_customers` already contains one row per customer, selecting directly from it without re-aggregating is also appropriate; use the query matching the actual mart schema.

### C6. Number of rows rejected today, by file and by reason

**ETL SQL**

```sql
SELECT source\\\_file, failure\\\_reason, COUNT(\\\*) AS rejected\\\_rows
FROM etl\\\_quarantine
GROUP BY source\\\_file, failure\\\_reason
ORDER BY source\\\_file, rejected\\\_rows DESC;
```

**ELT SQL**

```sql
SELECT \\\_source\\\_file AS source\\\_file, failure\\\_reason,
       COUNT(\\\*) AS rejected\\\_rows
FROM quarantine\\\_orders
WHERE quarantine\\\_run\\\_id = '<RUN\\\_ID\\\_FOR\\\_TODAY>'
GROUP BY \\\_source\\\_file, failure\\\_reason
ORDER BY source\\\_file, rejected\\\_rows DESC;
```

**Result/evidence:** The latest inspected successful ELT audit recorded 80 quarantined rows for that run; the quarantine table contained 1,120 rows overall across runs. Replace `<RUN\\\_ID\\\_FOR\\\_TODAY>` with the actual Airflow run ID. The ETL audit recorded 121 quarantined rows. Confirm the actual ETL quarantine table name/columns before executing the sample query; adapt `etl\\\_quarantine`, `source\\\_file`, and `failure\\\_reason` to the implemented schema if they differ.

### data-quality investigation queries

These are diagnostic queries, separate from the six business-reporting questions. They help investigate missing customer references and negative or otherwise invalid order amounts. Run against the relevant database and preserve the output as evidence.

**ELT — orders with missing customer references**

```sql
SELECT o.order\\\_id, o.customer\\\_id, o.\\\_source\\\_file, o.dq\\\_status, o.failure\\\_reason
FROM stg\\\_orders\\\_current o
LEFT JOIN stg\\\_customers c ON o.customer\\\_id = c.customer\\\_id
WHERE o.customer\\\_id IS NULL
   OR TRIM(o.customer\\\_id) = ''
   OR c.customer\\\_id IS NULL
ORDER BY o.order\\\_id;
```

**ETL — orders with missing customer references**

```sql
SELECT f.order\\\_id, f.customer\\\_id
FROM etl\\\_fact\\\_orders f
LEFT JOIN etl\\\_dim\\\_customer c ON f.customer\\\_id = c.customer\\\_id
WHERE f.customer\\\_id IS NULL OR c.customer\\\_id IS NULL
ORDER BY f.order\\\_id;
```

**ELT — negative order amounts and amount-calculation mismatches**

```sql
SELECT order\\\_id, quantity, unit\\\_price, discount\\\_pct, order\\\_amount,
       ROUND(quantity \\\* unit\\\_price \\\* (1 - discount\\\_pct / 100), 2) AS expected\\\_amount,
       \\\_source\\\_file, dq\\\_status, failure\\\_reason
FROM stg\\\_orders
WHERE order\\\_amount < 0
   OR ABS(order\\\_amount - ROUND(quantity \\\* unit\\\_price \\\* (1 - discount\\\_pct / 100), 2)) > 0.01
ORDER BY order\\\_id;
```

**ETL — negative or invalid order amounts**

```sql
SELECT order\\\_id, quantity, unit\\\_price, discount\\\_pct, order\\\_amount,
       ROUND(quantity \\\* unit\\\_price \\\* (1 - discount\\\_pct / 100), 2) AS expected\\\_amount
FROM etl\\\_fact\\\_orders
WHERE order\\\_amount < 0
   OR ABS(order\\\_amount - ROUND(quantity \\\* unit\\\_price \\\* (1 - discount\\\_pct / 100), 2)) > 0.01
ORDER BY order\\\_id;
```

**Customer profile checks (ELT staging)**

```sql
SELECT customer\\\_id, full\\\_name, email, phone, dq\\\_status, failure\\\_reason
FROM stg\\\_customers
WHERE customer\\\_id IS NULL OR TRIM(customer\\\_id) = ''
   OR full\\\_name IS NULL OR TRIM(full\\\_name) = ''
   OR (email IS NOT NULL AND email NOT LIKE '%\\\_@\\\_%.\\\_%')
   OR (phone IS NOT NULL AND LENGTH(REGEXP\\\_REPLACE(phone, '\\\[^0-9]', '', 'g')) < 10)
ORDER BY customer\\\_id;
```

**Verified reference-integrity result:** ETL reported 119 missing dimension references: 28 customer, 86 product, and 5 store references. Do not interpret these counts as the exact results of the sample queries above unless the same filters and tables were used. Negative-order-amount and customer-profile query counts were not available in the inspected evidence; run the queries and insert the actual outputs rather than guessing.

# 

# Data Governance \& Operational recommendations 

Ownership: 

1. who should own each dataset 

   1. Orders -  Orders
   2. Payments - Finance 
   3. Customers - CRM 
   4. Products -CRM  
   5. Stores - Orders
   6. warehouse tables -data engineering team
2.  Who approves a change to a quality rule, such as the 120-minute delivery limit?

 Business owners

3. Data dictionary: write a short dictionary for your fact and dimension tables: column, type, meaning, source, allowed values, PII yes/no.
* Fact table: records business events or measurable activity, such as orders, payments, and deliveries.
* Dimension tables: provide descriptive context for those events, such as customers, products, and stores.



### Fact table: `etl\_fact\_orders`

Source: `orders.csv` and `orders\_2026-10-01\_increment.csv` · Order management system

|**Column**|**Type**|**Meaning**|**Allowed values / rule**|**PII?**|
|-|-|-|-|-|
|order\_id|VARCHAR|Unique order identifier|Non-null; unique in final fact|No|
|order\_ts|TIMESTAMP|Date and time order was placed|Valid timestamp; not in future|No|
|customer\_id|VARCHAR|Customer reference|Must match customer dimension|No|
|store\_id|VARCHAR|Store fulfilling the order|Must match store dimension|No|
|product\_id|VARCHAR|Product reference|Must match product dimension|No|
|quantity|INTEGER|Number of units ordered|Positive integer|No|
|unit\_price|DECIMAL(10,2)|Price per unit before discount|Non-negative|No|
|discount\_pct|DECIMAL(5,2)|Percentage discount|0–100|No|
|order\_amount|DECIMAL(10,2)|Net order amount after discount|Must equal quantity × unit price × (1 − discount / 100), rounded to 2 decimals|No|
|payment\_mode|VARCHAR|Selected payment method|UPI, Card, Cash on Delivery, Wallet|No|
|order\_status|VARCHAR|Current order state|DELIVERED, CANCELLED, RETURNED|No|
|channel|VARCHAR|Channel through which order was placed|Source-defined channel values; validate against source data|No|
|delivery\_minutes|INTEGER|Time taken to deliver the order|Normally 8–35 minutes; required for DELIVERED orders|No|
|order\_date|DATE|Date derived from order timestamp|Valid date derived from `order\_ts`|No|
|net\_revenue|DECIMAL(10,2)|Revenue after discount for eligible orders|Calculate from net order amount; only DELIVERED orders count as revenue|No|
|gross\_margin|DECIMAL(10,2)|Revenue minus product cost|net\_revenue − quantity × cost\_price|No|
|within\_15\_min|BOOLEAN|Indicates delivery within 15 minutes|TRUE or FALSE; derived for delivered orders|No|



###  Fact table: `etl\_payment\_reconciliation`

Source: `payments.csv` · Payment gateway, joined to order data

|**Column**|**Type**|**Meaning**|**Allowed values / rule**|**PII?**|
|-|-|-|-|-|
|payment\_id|VARCHAR|Unique payment transaction identifier|Non-null; unique per payment|No|
|order\_id|VARCHAR|Order associated with the payment|Must match an order, where applicable|No|
|payment\_ts|TIMESTAMP|Payment transaction timestamp|Valid timestamp|No|
|payment\_mode|VARCHAR|Payment method used|UPI, Card, Cash on Delivery, Wallet|No|
|amount\_paid|DECIMAL(10,2)|Amount recorded by the gateway|Numeric; validate against order amount and payment status|No|
|payment\_status|VARCHAR|Gateway transaction status|Source-defined values; standardise and validate|No|
|gateway\_ref|VARCHAR|Gateway transaction reference|Source-provided reference|No|
|order\_amount|DECIMAL(10,2)|Expected amount from the order|Must match order calculation|No|
|difference|DECIMAL(10,2)|Difference between payment and order amounts|amount\_paid − order\_amount|No|
|reconciliation\_status|VARCHAR|Reconciliation outcome|For example, MATCH or AMOUNT\_MISMATCH; use implemented values|No|
|reason|VARCHAR|Explanation for a mismatch|Controlled reason text, such as amount mismatch|No|

Note: The reconciliation columns beyond the original payment fields depend on your implemented schema. Retain only columns that actually exist in `etl\_payment\_reconciliation`.

### Dimension table: `etl\_dim\_customer`

Source: `customers.csv` · Customer relationship management (CRM)

|**Column**|**Type**|**Meaning**|**Allowed values / rule**|**PII?**|
|-|-|-|-|-|
|customer\_id|VARCHAR|Unique customer identifier|Non-null; unique after deduplication|No|
|full\_name|VARCHAR|Customer's name|Non-empty where required|Yes|
|email|VARCHAR|Customer email address|Valid email format; mask in reporting|Yes|
|phone|VARCHAR|Customer telephone number|Valid phone format; mask in reporting|Yes|
|city|VARCHAR|Customer's city|Source-provided city|No|
|area|VARCHAR|Customer locality or area|Source-provided area|Potentially|
|pincode|VARCHAR|Postal code|Valid source postal-code format|Potentially|
|signup\_date|DATE|Date customer registered|Valid date|No|
|loyalty\_tier|VARCHAR|Customer loyalty classification|Source-defined tiers; validate against source values|No|
|is\_active|BOOLEAN|Whether customer account is active|TRUE or FALSE|No|



### Dimension table: `etl\_dim\_product`

Source: `products.csv` · Product catalogue

|**Column**|**Type**|**Meaning**|**Allowed values / rule**|**PII?**|
|-|-|-|-|-|
|product\_id|VARCHAR|Unique product identifier|Non-null; unique after deduplication|No|
|product\_name|VARCHAR|Product display name|Non-empty|No|
|category|VARCHAR|Main product category|Source-defined categories|No|
|sub\_category|VARCHAR|Product subcategory|Source-defined subcategories|No|
|brand|VARCHAR|Product brand|Source-provided brand|No|
|mrp|DECIMAL(10,2)|Maximum retail price|Non-negative|No|
|cost\_price|DECIMAL(10,2)|Cost per unit to the business|Non-negative; used for margin calculation|No|
|unit|VARCHAR|Selling or measurement unit|Source-defined units|No|
|is\_perishable|BOOLEAN|Whether the product is perishable|TRUE or FALSE|No|
|launch\_date|DATE|Product launch date|Valid date|No|

### Dimension table: `etl\_dim\_store`

Source: `stores.csv` · Store master data

|**Column**|**Type**|**Meaning**|**Allowed values / rule**|**PII?**|
|-|-|-|-|-|
|store\_id|VARCHAR|Unique store identifier|Non-null; unique|No|
|store\_name|VARCHAR|Store display name|Non-empty|No|
|zone|VARCHAR|Geographic or operational zone|Source-defined zones|No|
|area|VARCHAR|Store locality|Source-provided area|No|
|pincode|VARCHAR|Store postal code|Valid source postal-code format|No|
|open\_date|DATE|Date store opened|Valid date|No|
|manager\_name|VARCHAR|Store manager's name|Source-provided name|Yes|
|capacity\_orders\_per\_day|INTEGER|Daily order-handling capacity|Non-negative integer|No|

### &#x20;ELT raw, staging and mart layers



|**Layer**|**Tables**|**Data dictionary **|
|-|-|-|
|Raw|`raw\_orders`, `raw\_payments`, `raw\_customers`, `raw\_products`, `raw\_stores`|Preserve source columns without cleaning; all source values stored as text, plus `\_loaded\_at`, `\_source\_file` and `\_run\_id`. Customer raw data contains PII.|
|Staging|`stg\_orders`, `stg\_payments`, `stg\_customers`, `stg\_products`, `stg\_stores`|Cast columns to appropriate types, standardise values, deduplicate, mask PII and add `dq\_status` and `failure\_reason`.|
|Current-order staging|stg\_orders\_current|Current order state after applying incremental updates; `order\_id` is the merge key.|
|Reporting marts|`mart\_daily\_store\_kpis`, `mart\_category\_margin`, `mart\_delivery\_sla`, `mart\_payment\_reconciliation`, `mart\_top\_customers`|Document the actual output columns and aggregation rules. Customer reporting must not expose raw email or phone.|



4. **Lineage:** pick one number on `mart\_daily\_store\_kpis` and trace it back to the exact source file and rows. Can you do it in ETL? In ELT? Which is easier, and why?

### Revinew

₹4,510.15

Store S09 · NammaMart Indiranagar · 29 September 2026

Delivered orders 8

Average delivery time 21.125 minutes

Zone East

* ** Trace the mart value to its contributing orders**

duckdb.connect('/usr/local/airflow/include/data/warehouse\_reetu.duckdb', read\_only=True)

print(c.execute("SELECT order\_id, order\_ts, store\_id, order\_status, order\_amount, \_source\_file FROM stg\_orders WHERE CAST(order\_ts AS DATE) = DATE '2026-09-29' AND store\_id = 'S09' AND order\_status = 'DELIVERED' AND dq\_status = 'PASS' ORDER BY order\_id").df().to\_string(index=False))

Output:  

|**Order ID**|**Order amount**|
|-|-|
|ORD002239|₹327.60|
|ORD002253|₹557.60|
|ORD002257|₹684.00|
|ORD002272|₹416.00|
|ORD002304|₹1,521.00|
|ORD002309|₹238.00|
|ORD002312|₹598.50|
|ORD002317|₹167.45|
|Total|₹4,510.15|

Source File Orders 

|**Order ID**|**Source file**|**CSV line**|
|-|-|-|
|ORD002239|orders.csv|2288|
|ORD002253|orders.csv|1272|
|ORD002257|orders.csv|2383|
|ORD002272|orders.csv|74|
|ORD002304|orders.csv|493|
|ORD002309|orders.csv|1668|
|ORD002312|orders.csv|171|
|ORD002317|orders.csv|1735|

ETL: Trace the mart/report value to the transformed fact table, identify the eight contributing order IDs, and match those IDs back to the source CSV rows. This is possible, but transformations can make the path harder to follow if source metadata is not retained.

ELT: Trace the mart value through the staging/current-order tables to the raw records, using `order\_id` and `\_source\_file`, then match each order to its original CSV line. This is easier to demonstrate in your pipeline because the raw layer preserves source-file metadata.



5. Personal data: list every column in the dataset that is personal data. How did you mask it, and why mask rather than delete? Which Indian data protection law would apply to NammaMart's customer data, and what does it expect?



|**Column**|**Personal data?**|**Reason**|
|-|-|-|
|customer\_id|Yes,|Identifies or links to a customer record|
|full\_name|Yes|Directly identifies the customer|
|email|Yes|Personal contact information|
|phone|Yes|Personal contact information|
|city|Potentially|Reveals location when linked to a customer|
|area|Potentially|Narrows down the customer's location|
|pincode|Potentially|Location information that may help identify someone when combined with other fields|
|signup\_date|Potentially|Customer-related activity information|
|loyalty\_tier|Potentially|Customer profile information|
|is\_active|Potentially|Information about the customer's relationship with NammaMart|

ETL code masks the `email` and `phone` columns in the customer dimension before joining customer data with orders.

|**Column**|**Masking applied**|**Example**|
|-|-|-|
|email|Keeps the first two characters and replaces the remainder with a generic masked suffix|ri\*\*\*@\*\*\*|
|phone|Replaces all but the last four characters with asterisks|\*\*\*\*\*\*1234|

This is the logic implemented in your ETL code. The assignment also requires email and phone to be masked in every reporting table, so the ELT reporting outputs must meet the same requirement.

Why mask rather than delete? 

We mask personal information rather than deleting the customer records because NammaMart still needs the data for legitimate business analysis. 

Which Indian data protection law applies? 

Digital Personal Data Protection Act, 2023 (DPDP Act) 

6. Access control: who should read raw, staging, mart and quarantine tables? Raw customers contains unmasked phone numbers: who, if anyone, should see it?



|**Data layer**|**Who should have access?**|**Reason**|
|-|-|-|
|Raw|Restricted data engineers, pipeline service accounts and authorised data custodians|Contains original, unmodified source data, including unmasked customer information.|
|Staging|Data engineers and data-quality teams; service accounts that need it|Used to validate, clean and transform data. Access to sensitive columns should remain restricted.|
|Mart|Finance, business analysts, operations managers and authorised reporting users|Contains business-ready metrics for reporting and decision-making. Email and phone must be masked.|
|Quarantine|Restricted data engineers, data-quality owners and authorised custodians|Contains rejected records that may include personal data and sensitive validation details. Access is needed to investigate and correct issues.|



### Who should see unmasked phone numbers in raw `customers`?

Only explicitly authorised personnel and service accounts with a genuine operational need. Finance and business analysts should not have direct access to raw phone numbers. 



7. Retention: how long should raw data, quarantine files and masked customer data be kept? What happens after that?

define retention periods based on business needs, audit requirements, privacy obligations and applicable legal requirements. The periods below are proposed project policies

|**Data type**|**Proposed retention period**|**What happens afterward?**|
|-|-|-|
|Raw data|90 days, unless a longer period is required for audit or legal purposes|Securely delete or archive under an approved retention policy.|
|Quarantine files|30 days after the issue is resolved, subject to audit requirements|Delete securely after investigation and remediation; retain only necessary audit metadata.|
|Masked customer data|12 months, reviewed periodically|Delete or further anonymise data that is no longer needed for reporting.|



8. Secrets: where are credentials (for example SLACK\_WEBHOOK\_URL) stored in your setup, and why must they never be in the DAG file or on GitHub?

   1. credentials such as `SLACK\_WEBHOOK\_URL` should be stored in Airflow Connections or a secrets backend, not hardcoded in the DAG file. 

|**Secret storage option**|**How it is used**|
|-|-|
|Airflow Connections|Store connection details securely and retrieve them at runtime.|
|Environment variables|Supply secrets to the Airflow containers through environment configuration, without putting them in source code.|
|Secrets manager|For production, use a service such as AWS Secrets Manager to centralise access, rotation and auditing.|

9. \\
10. Audit: finance asks, "Pick any order that was rejected. Show it exactly as received, the rule it broke, and prove it isn't in the CFO's revenue total." Show how each pipeline answers.



|Audit requirement|ETL|ELT|
|-|-|-|
|Original source record|Quarantine CSV|raw\_orders|
|Validation reason|`failure\_reason` in quarantine|`failure\_reason` in staging/quarantine|
|Rejected records in warehouse|Excluded from `etl\_fact\_orders`|Retained in raw; excluded from eligible reporting records|
|Proof of revenue exclusion|Check absence from `etl\_fact\_orders` and reconcile report totals|Check failed staging status and reconcile mart totals|
|Audit advantage|Bad records are stopped before fact loading|Original records are retained for investigation and replay|



11. Change history: an order was DELIVERED on 3 September and RETURNED on 1 October. After your incremental load, what does each pipeline show for September revenue? Which answer does finance want, and how would you keep both views?



|**Aspect**|**ETL pipeline**|**ELT pipeline**|
|-|-|-|
|Before incremental load|Order is `DELIVERED`; its amount contributes to September revenue.|Same: order is `DELIVERED` and contributes to September revenue.|
|After incremental load|If ETL updates the existing fact record, the order becomes `RETURNED` and is excluded from current September revenue. If ETL does not apply the correction, the old delivered status remains.|The assignment's incremental merge updates the existing order in `stg\_orders\_current` to `RETURNED`; the current-state September mart should exclude its amount.|
|Historical state|Preserve previous order versions in a separate history table before updating the fact record. |The raw layer retains original and incremental source records, while a versioned history table preserves each order’s status changes and timestamps. |









|**#**|**Experiment**|**Expected result**|**Observed result**|**Evidence location**|**What to change / improvement**|
|-|-|-|-|-|-|
|1|Happy path|Both pipelines complete successfully, load data, and record audit and DQ results.|Latest verified ETL audit: SUCCESS; 5,212 extracted, 2,316 loaded, 121 quarantined. Latest verified ELT audit: SUCCESS; 5,372 extracted, 5,372 loaded, 80 quarantined. ELT database currently has 2,572 raw orders, 2,550 staging/current orders, 32 audit records, and 96 DQ records.|ETL: nammamart.duckdb → pipeline\_runs, dq\_results. ELT: warehouse\_reetu.duckdb → raw\_orders, stg\_orders, stg\_orders\_current, pipeline\_runs, dq\_results; Airflow DAG run history.|Clarify audit counting logic and reconcile per-run audit counts with table-level counts.|
|2|Re-run / idempotency|Rerunning the same input should not create duplicate current-state orders or duplicate business results.|stg\_orders and stg\_orders\_current each contain 2,550 rows. No duplicate order\_id groups were detected in stg\_orders\_current. Before/after comparison for a controlled rerun has not been captured.|warehouse\_reetu.duckdb: stg\_orders, stg\_orders\_current; Airflow DAG run history.|Capture table counts and business-key comparisons before and after rerunning the same input.|
|3|Incremental load|New records should be inserted and corrections to existing records should update current-state data without duplication.|raw\_orders contains 2,572 rows; stg\_orders and stg\_orders\_current each contain 2,550. Exact inserted/updated counts are not established by these counts alone.|warehouse\_reetu.duckdb: raw\_orders, stg\_orders, stg\_orders\_current, raw\_ingestion\_log; DAG logs.|Record inserted, updated, and unchanged counts for a dedicated incremental run.|
|4|Missing source file|A missing required file should trigger a clear, controlled failure or alert.|Dedicated missing-file injection test not verified.|Airflow task logs; source-file validation task.|Test with a required file absent and capture task state, error message, and audit outcome.|
|5|Five bad data rows|Invalid records should be detected, rejected or quarantined, and reported by DQ checks.|ELT DQ results show failures: required fields 24; raw order-ID uniqueness 22; business rules 19; amount accuracy 15; reference consistency 32; timeliness 7. The specific five-row injection test is not verified. The quarantine table contains 1,120 rows overall; latest successful ELT audit records 80 quarantined for that run.|warehouse\_reetu.duckdb: dq\_results, quarantine\_orders, pipeline\_runs; Airflow logs.|Verify each of the five injected records and record its DQ check and quarantine reason.|
|6|Schema change|Unexpected schema changes should be detected and produce a clear failure or alert.|Dedicated schema-change test not verified.|Airflow task logs; schema-validation code.|Test renaming order\_amount to total and capture the schema validation result.|
|7|Volume anomaly|An unusually small input volume should trigger a warning or failure.|Dedicated 50-order volume-anomaly test not verified.|Airflow task logs; source counts; dq\_results.|Define a minimum-volume threshold and test a 50-order input.|
|8|Distribution drift|Unusual shifts in values or distributions should trigger a quality warning or alert.|Dedicated price-multiplier test not verified.|DQ checks, staging data, and Airflow task logs.|Test multiplying one store's unit\_price by 100 and validate a distribution-drift alert.|
|9|Freshness|Stale source data should be detected and reported.|Dedicated test with the latest order timestamp 30 days old not verified.|Timestamp fields; dq\_results; Airflow task logs.|Define a freshness threshold and record the observed data age and alert outcome.|
|10|Recovery after failure|After correcting the cause and clearing the failed task, the pipeline should recover without duplicate or inconsistent output.|Airflow history contains failed ELT runs on 20 October followed by successful runs. A specific Clear-and-rerun recovery test has not been verified.|Airflow DAG/task history; pipeline\_runs; target tables.|Run a controlled failure-and-recovery test, then verify final status, row counts, and idempotency.|









|**Finding**|**Evidence**|**Improvement**|
|-|-|-|
|Audit status mismatch|Recent Airflow runs show `success`, while 30 audit records retain `DagRunState.RUNNING`. The audit task derives status from XCom outputs and a fixed DQ count of six.|Derive status from actual task/DAG outcomes rather than relying only on XCom presence and a fixed DQ count. Validate the status against Airflow run history.|
|Misleading row counts|`rows\_extracted` and `rows\_loaded` both receive the sum of five raw-table counts.|Record extraction and loading counts from the relevant tasks separately.|
|Quarantine count|Audit task counts rows from `quarantine\_orders` filtered by `quarantine\_run\_id`.|Confirm the quarantine run identifier matches the current DAG run and compare the result with the quarantine task's XCom count.|





## Part G — Recommendation to the CTO

**Recommendation: adopt a hybrid ETL and ELT approach.**

* **ETL for finance-facing curated facts and reports:** validate critical fields, reference integrity, and payment reconciliation before records reach trusted reporting tables.
* **ELT for auditable raw history and flexible analytics:** preserve source records and file/run metadata, then transform through staging and reporting marts.

## 
Customer clarification questions worth asking
For this assignment, I would clarify these points if the requirements do not already specify the answers:
1. Negative order amounts: Should these records be quarantined, rejected, or corrected at source?
2. Delivery SLA: Is the 120-minute limit the official threshold, and does the 15-minute target apply to every store?
3. Payment reconciliation: Should only successful payments be reconciled against order amounts?
4. Customer privacy: Which customer attributes may appear in business reports, and must names be masked along with email and phone?
5. Data quality: Should records with missing customer, product, or store references be excluded from reporting or retained with an exception flag?
# Submission and evaluation

Submit one GitHub repository link (your fork or branch of the class repo). Your trainer will announce the deadline.

Submission checklist

* dags/nammamart\_etl\_<your\_name>.py and dags/nammamart\_elt\_<your\_name>.py, both parsing with no import errors
* Helper code in include/ (quality checks, masking functions) and SQL files in include/sql/
* SUBMISSION.md containing: Data Issues Log (Part 0), answers to Part C, governance answers (Part E), observability results table (Part F), recommendation (Part G)
* Screenshots: both DAGs in Graph view (green run), the schedule showing 9:00 AM IST, one quarantine file, query results from dq\_results, pipeline\_runs and the payment reconciliation table
* Answers to all six business questions, as SQL plus result, from both pipelines
* No API keys, passwords, webhook URLs or unmasked customer data in the repo outside include/data/

