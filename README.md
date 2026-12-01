# Olist Data Warehouse on Hadoop

**A Kimball dimensional data warehouse for Brazilian e-commerce, built end to end on the Hadoop stack: ingestion, star schema, validation and scheduled orchestration.**

![Hortonworks HDP 2.5](https://img.shields.io/badge/Hortonworks-HDP_2.5-2E7D32)
![Apache Spark 2.0](https://img.shields.io/badge/Apache_Spark-2.0-E25A1C?logo=apachespark&logoColor=white)
![Apache Hive 1.2](https://img.shields.io/badge/Apache_Hive-1.2-FDEE21?logo=apachehive&logoColor=black)
![Apache Oozie](https://img.shields.io/badge/Apache_Oozie-4.2-6E4C13)
![HDFS + YARN](https://img.shields.io/badge/HDFS_%2B_YARN-Hadoop_2.7-66CCFF?logo=apachehadoop&logoColor=black)
![Ambari](https://img.shields.io/badge/Managed_by-Ambari-1F6FB2)
![Modelling](https://img.shields.io/badge/Modelling-Kimball_star_schema-8E44AD)

The [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (about 100k orders placed between 2016 and 2018) is pulled from the Kaggle API, validated, and loaded into an immutable raw zone in HDFS. Spark then turns it into a **star schema of 7 dimensions and 4 fact tables**, designed with the four-step method from Ralph Kimball's *The Data Warehouse Toolkit* (chapters 1–3). The star schema is published in Hive for SQL access, and **Oozie runs the whole batch on a daily, data-triggered schedule**, with quality gates that stop the pipeline if the data fails a check.

---

## Contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [Dimensional model](#dimensional-model)
- [Results](#results)
- [Tech stack](#tech-stack)
- [Repository layout](#repository-layout)
- [Getting started](#getting-started)
- [Running the pipeline](#running-the-pipeline)
- [Data quality](#data-quality)
- [Data rules](#data-rules)
- [Engineering conventions](#engineering-conventions)
- [Design decisions](#design-decisions)
- [Limitations](#limitations)
- [Roadmap](#roadmap)
- [Acknowledgements](#acknowledgements)

---

## Highlights

- **Kimball four-step design.** One fact table per business process, each declared at atomic grain, with conformed dimensions shared across processes.
- **Three fact table types in practice:**
  - transaction facts for items, payments and reviews
  - an **accumulating snapshot** that follows each order through five milestones
- **SCD Type 2 customer history.** A point-in-time lookup during the fact load means every sale is reported against where the customer lived *when they bought*.
- **Role-playing dimensions.** One date dimension serves 9 date roles; one geography dimension serves customer and seller locations.
- **Reconciled to the cent.** Fact totals are checked against the raw data on every run (R$ 13,591,643.70 in item revenue).
- **Automated and data-triggered.** An Oozie coordinator starts the batch only when ingestion has written its `_SUCCESS` flag.
- **Quality gates.** Duplicate keys or a failed reconciliation make the job exit non-zero, which stops the workflow before bad data reaches Hive.
- **Nothing hard-coded.** Paths, database and memory settings live in one config file. Every reported figure, including the date dimension's calendar range, is computed from the data at run time.
- **Idempotent and reproducible.** Re-running a load date replaces its output, the raw zone is never modified, and the sandbox always runs a committed Git version.

---

## Architecture

```mermaid
flowchart LR
    K[("Kaggle API<br/>olistbr/brazilian-ecommerce")]

    subgraph MAC["Mac (extraction side)"]
        E["extract_kaggle.sh<br/>download + MANIFEST.tsv (md5)"]
        T["transfer_to_sandbox.sh<br/>scp over SSH"]
    end

    subgraph SB["HDP 2.5 sandbox (Ambari)"]
        I["ingest_olist.sh<br/>validate: presence, md5, row counts"]

        subgraph HDFS["HDFS"]
            RAW[("raw zone<br/>CSV, immutable<br/>load_date=YYYY-MM-DD")]
            CUR[("curated zone<br/>Parquet star schema")]
        end

        SP["Spark 2.0 on YARN<br/>build_dims.py → build_facts.py<br/>+ quality gates"]
        HV["Hive 1.2<br/>external tables + business queries"]
        OZ{{"Oozie<br/>workflow + daily coordinator"}}
    end

    K --> E --> T --> I --> RAW
    RAW -- "_SUCCESS flag" --> OZ
    OZ -. orchestrates .-> SP
    OZ -. orchestrates .-> HV
    RAW --> SP --> CUR --> HV
```

### Batch workflow (Oozie)

Each step starts only when the previous one succeeds. Any failure ends the run and reports the failed step.

```mermaid
flowchart LR
    S((start)) --> C{"raw _SUCCESS<br/>for load_date?"}
    C -- no --> X1["kill:<br/>no-raw-load"]
    C -- yes --> D["build dims"] --> F["build facts"] --> HD["Hive DDL<br/>dims"] --> HF["Hive DDL facts<br/>+ partitions"] --> Q["business<br/>queries"] --> M["write batch<br/>_SUCCESS"] --> E((end))
    D -. error .-> X2["kill: fail"]
    F -. error .-> X2
    HD -. error .-> X2
    HF -. error .-> X2
    Q -. error .-> X2
```

### HDFS layout

| Path | Contents |
|---|---|
| `/data/olist/raw/<table>/load_date=<date>/` | Source CSVs exactly as delivered, one folder per load |
| `/data/olist/raw/_ingest/load_date=<date>/_SUCCESS` | Written by ingestion when a load is complete and validated |
| `/data/olist/curated/dim_*/`, `/data/olist/curated/fact_*/` | Parquet star schema |
| `/data/olist/curated/_batch/load_date=<date>/_SUCCESS` | Written by Oozie when the batch for that load has finished |
| `/apps/olist/` | Deployed code, including the Oozie application |

---

## Dimensional model

### Bus matrix

Rows are business processes, each with its own fact table. Columns are the conformed dimensions they share. The numbers count how many roles a dimension plays in a fact table.

| Business process | Fact table | Type | Grain | Date | Customer | Geography | Seller | Product | Payment type | Order status |
|---|---|---|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| Selling items | `fact_order_item` | Transaction | One item on an order | ✓ ×2 | ✓ | ✓ ×2 | ✓ | ✓ | | |
| Fulfilling orders | `fact_order_fulfillment` | Accumulating snapshot | One order | ✓ ×5 | ✓ | ✓ | | | | ✓ |
| Collecting payment | `fact_payment` | Transaction | One payment on an order | ✓ | ✓ | | | | ✓ | |
| Customer feedback | `fact_review` | Transaction | One order (latest review) | ✓ ×2 | ✓ | | | | | |

`order_id` is kept on every fact as a **degenerate dimension**. It links the four processes for drill-across analysis.

### Star schema

```mermaid
erDiagram
    dim_date        ||--o{ fact_order_item        : "purchase / shipping limit"
    dim_customer    ||--o{ fact_order_item        : "buyer (SCD2 version)"
    dim_geography   ||--o{ fact_order_item        : "customer / seller location"
    dim_seller      ||--o{ fact_order_item        : sells
    dim_product     ||--o{ fact_order_item        : "item sold"
    dim_date        ||--o{ fact_order_fulfillment : "5 milestones"
    dim_customer    ||--o{ fact_order_fulfillment : buyer
    dim_order_status ||--o{ fact_order_fulfillment : status
    dim_date        ||--o{ fact_payment           : purchase
    dim_customer    ||--o{ fact_payment           : payer
    dim_payment_type ||--o{ fact_payment          : method
    dim_date        ||--o{ fact_review            : "created / answered"
    dim_customer    ||--o{ fact_review            : reviewer

    fact_order_item {
        int purchase_date_key FK
        int customer_key FK
        int seller_key FK
        int product_key FK
        string order_id "degenerate dim"
        int order_item_id
        decimal price
        decimal freight_value
        decimal gross_amount
    }
    fact_order_fulfillment {
        int purchase_date_key FK
        int approved_date_key FK
        int carrier_date_key FK
        int delivered_date_key FK
        int estimated_date_key FK
        int order_status_key FK
        string order_id "degenerate dim"
        double total_lead_days
        int is_late
        decimal order_value
    }
    fact_payment {
        int purchase_date_key FK
        int payment_type_key FK
        string order_id "degenerate dim"
        int payment_sequential
        decimal payment_value
        int installments
    }
    fact_review {
        int review_created_date_key FK
        int customer_key FK
        string order_id "degenerate dim"
        int review_score
        double response_hours
    }
    dim_customer {
        int customer_key PK
        string customer_unique_id
        string state
        string region
        timestamp effective_from
        timestamp effective_to
        boolean is_current
    }
    dim_date {
        int date_key PK "YYYYMMDD"
        date full_date
        int year
        int month
        boolean is_weekend
        boolean is_holiday
    }
```

### Dimensions

| Dimension | Rows | History | Notes |
|---|--:|---|---|
| `dim_date` | 1,828 | Static | Smart key `YYYYMMDD`. Calendar range derived from the data. Brazilian national holidays, including Easter-based Carnaval, Good Friday and Corpus Christi |
| `dim_geography` | 19,016 | Type 1 | One row per zip prefix. Most frequent city/state per prefix, mean coordinates within Brazil, flattened into a city → state → region hierarchy |
| `dim_customer` | 96,356 | **SCD Type 2** | New version on every change of location. 252 customers have history |
| `dim_seller` | 3,096 | Type 1 | |
| `dim_product` | 32,952 | Type 1 | Categories translated to English, source misspellings corrected, weight bands |
| `dim_payment_type` | 6 | Static | |
| `dim_order_status` | 9 | Static | `is_terminal` and `is_successful` flags |

Every dimension has a surrogate key and a **`-1` Unknown member**, so a fact row can always join to every dimension.

### Fact tables

| Fact | Rows | Partitioned by | Key measures |
|---|--:|---|---|
| `fact_order_item` | 112,650 | `purchase_year` | price, freight, gross amount (additive) |
| `fact_order_fulfillment` | 99,441 | — | approval, carrier and delivery lag days; days late; late flag; item count; order value |
| `fact_payment` | 103,886 | `purchase_year` | payment value (additive), instalments |
| `fact_review` | 98,673 | — | review score, response hours, has-comment flags |

---

## Results

`hive/queries.sql` runs 16 queries against the star schema. They check referential integrity, answer a business question for each process, and combine processes by drilling across conformed dimensions. Highlights from the validated run:

| Question | Answer |
|---|---|
| Are all fact keys resolvable? | **0 orphan keys** across all facts |
| How did sales develop? | From R$120k (Jan 2017) to about R$1M a month in 2018. Peak in **Nov 2017 (Black Friday): R$1.01M** |
| Top category by revenue? | Health & beauty (R$1.26M) |
| Does weight drive freight? | Average freight R$15 under 500 g, R$55 over 10 kg |
| Weekday vs weekend vs holiday? | R$24.1k average daily sales on weekdays, R$17.6k on weekends, R$16.8k on holidays |
| How fast is fulfilment? | Approval → carrier hand-off fell from 13.0 days (2016) to 2.7 days (2018) |
| Where are deliveries late most often? | Alagoas, 21.5% late. São Paulo: 4.5% late, 8.8-day average delivery |
| How do customers pay? | Credit card is 78.3% of payment value; larger payments are split into more instalments |
| **Do late deliveries hurt reviews?** *(drill-across: fulfilment × feedback)* | **On time: 4.29 ★ · Late: 2.27 ★ (53.8% one-star) · Not delivered: 1.75 ★** |

The last question can't be answered from any single source table. It needs two business processes joined through their shared keys, which is what the dimensional model is for.

---

## Tech stack

| Layer | Technology | Role |
|---|---|---|
| Platform | Hortonworks HDP 2.5 sandbox, Apache Ambari | Cluster services, configuration and monitoring |
| Storage | HDFS | Raw (CSV) and curated (Parquet) zones |
| Compute | Apache Spark 2.0 (PySpark, Python 2.6) on YARN | Profiling, dimension and fact builds |
| SQL access | Apache Hive 1.2 (HiveServer2, Tez), Beeline | External tables, business queries |
| Orchestration | Apache Oozie 4.2 | Workflow, coordinator, SSH and HDFS actions |
| Ingestion | Kaggle API, Bash, SSH/SCP | Extraction, transfer, validation |
| Version control | Git, GitHub | Source of truth for every deployment |

The project deliberately uses the versions that Ambari installs and integrates in HDP 2.5, and works within their limits (see [Design decisions](#design-decisions)).

---

## Repository layout

```
olist-dw-hadoop/
├── conf/
│   └── olist.conf              # every path and setting, in one place (no secrets)
├── ingest/
│   ├── extract_kaggle.sh       # Mac: download from Kaggle, write MANIFEST.tsv (md5)
│   ├── transfer_to_sandbox.sh  # Mac: copy a landing folder to the sandbox
│   └── ingest_olist.sh         # Sandbox: validate, load to raw, _SUCCESS flag, audit log
├── spark/
│   ├── common.py               # shared readers, surrogate keys, Unknown rows
│   ├── profile_olist.py        # data profiling and grain checks
│   ├── build_dims.py           # 7 dimensions + quality gate
│   └── build_facts.py          # 4 facts, surrogate key pipeline, reconciliation + quality gate
├── hive/
│   ├── ddl_dims.sql            # external tables over the dimension Parquet files
│   ├── ddl_facts.sql           # external tables over the facts (partitioned)
│   └── queries.sql             # integrity check + business and drill-across queries
├── oozie/
│   ├── workflow.xml            # batch pipeline for one load date
│   ├── coordinator.xml         # daily, data-triggered schedule
│   └── setup_ssh.sh            # one-time: key-based login for the oozie user
├── deploy.sh                   # Mac: ship the committed repo to the sandbox and HDFS
├── run_pipeline.sh             # Mac: extract → transfer → ingest
├── run_spark.sh                # Sandbox: submit a Spark job to YARN (sandbox-sized memory)
├── run_hive.sh                 # Sandbox: run a SQL file via Beeline, settings from the conf
└── run_oozie.sh                # Sandbox: validate / run / schedule / status / kill
```

---

## Getting started

### Prerequisites

- The **Hortonworks HDP 2.5 sandbox** running in VirtualBox, with these services started in Ambari: ZooKeeper, HDFS, YARN, MapReduce2, Hive, Spark2 and Oozie.
- **SSH port forwarding** from the host to the sandbox (`127.0.0.1:2222`).
- On the Mac: Python 3 with the `kaggle` package, Git, and an SSH client.
- A **Kaggle account** with an API token.

### One-time setup

**1. Store the Kaggle token** outside the repository. It's never committed: `.gitignore` excludes `.kaggle/`, `access_token` and `*.env`.
```bash
mkdir -p ~/.kaggle && chmod 700 ~/.kaggle
# save the token as ~/.kaggle/access_token, then:
chmod 600 ~/.kaggle/access_token
```

**2. Set up key-based SSH to the sandbox** with an alias in `~/.ssh/config`:
```
Host olist-sandbox
    HostName 127.0.0.1
    Port 2222
    User root
    IdentityFile ~/.ssh/id_ed25519
```

**3. Clone the repository and deploy it:**
```bash
git clone https://github.com/ayatirfann/olist-dw-hadoop.git
cd olist-dw-hadoop
./deploy.sh
```

**4. Create the Hive database and let Oozie run the scripts.** This step runs once:
```bash
ssh olist-sandbox "/opt/olist/app/run_hive.sh hive/ddl_dims.sql"
ssh olist-sandbox "/opt/olist/app/oozie/setup_ssh.sh"
```

---

## Running the pipeline

### 1. Ingest a load (Mac)

```bash
./run_pipeline.sh 2026-11-03      # extract from Kaggle → transfer → validate and load to HDFS
```

### 2. Build the warehouse

Run the whole batch through Oozie with one command:
```bash
ssh olist-sandbox "/opt/olist/app/run_oozie.sh run 2026-11-03"
ssh olist-sandbox "/opt/olist/app/run_oozie.sh status <job-id>"
```

Or put it on the daily, data-triggered schedule:
```bash
ssh olist-sandbox "/opt/olist/app/run_oozie.sh schedule 2026-11-03 2026-11-10"
```

Or run each step by hand:
```bash
ssh olist-sandbox "/opt/olist/app/run_spark.sh spark/build_dims.py 2026-11-03"
ssh olist-sandbox "/opt/olist/app/run_spark.sh spark/build_facts.py 2026-11-03"
ssh olist-sandbox "/opt/olist/app/run_hive.sh hive/ddl_dims.sql"
ssh olist-sandbox "/opt/olist/app/run_hive.sh hive/ddl_facts.sql"
ssh olist-sandbox "/opt/olist/app/run_hive.sh hive/queries.sql"
```

Spark reports are saved in `/opt/olist/logs/<job>.report.txt` and Hive output in `/opt/olist/logs/<script>.out`.

### 3. Query the star schema

```sql
-- revenue by customer region and year: one fact, one dimension, a surrogate key join
SELECT c.region, f.purchase_year, SUM(f.price) AS revenue
FROM olist_dw.fact_order_item f
JOIN olist_dw.dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.region, f.purchase_year;
```

### Development workflow

```
edit → git commit → git push → ./deploy.sh → run
```

The sandbox only ever runs code that has been committed. `deploy.sh` records the commit hash it deployed.

---

## Data quality

Data is checked at every stage. The pipeline stops at the first failure, so incomplete or inconsistent data never reaches users.

| Stage | Check | On failure |
|---|---|---|
| Extraction | All 9 source files present; MD5 checksum per file in `MANIFEST.tsv` | Stop before transfer |
| Ingestion | Files present, checksums match the manifest, minimum row counts | Stop; nothing loaded; logged to the audit log |
| Ingestion | `_SUCCESS` flag written only after every file is loaded | Downstream never starts |
| Orchestration | Workflow checks the raw `_SUCCESS` flag before any processing | Run killed (`no-raw-load`) |
| Dimension build | No duplicate surrogate keys | Exit 1 → workflow stops |
| Fact build | No duplicate grain keys; price, freight and payment totals equal raw totals | Exit 1 → workflow stops |
| Publishing | 0 orphan foreign keys (`queries.sql`, A1) | Reported in the query output |

**Validated run (load date 2026-11-03):**
- 0 duplicate keys in all 11 tables
- 0 orphan foreign keys
- Price R$ 13,591,643.70, freight R$ 2,251,909.54 and payments R$ 16,008,872.12, each identical in raw and fact
- Oozie batch **SUCCEEDED** on demand and on schedule (all 8 steps OK, about 7 minutes); correctly **refused** a load date with no raw data

---

## Data rules

Some decisions can't be settled by the source data, so they are made explicitly, documented here, and applied in code.

| Rule | Why | Effect | Where |
|---|---|---|---|
| A fact reference with no matching dimension row gets key **-1** (the Unknown member) | Every fact row must join to every dimension; null keys drop rows from joins | e.g. 278 orders whose customer zip is not in the geolocation file | `build_facts.py` |
| A milestone that hasn't happened yet gets date key **-1** ("Unknown / not yet occurred") | Accumulating snapshot rows exist before all their milestones are reached | 2,965 undelivered orders have `delivered_date_key = -1` | `build_facts.py` |
| Impossible date sequences are **flagged, not fixed** (`date_anomaly_flag = 1`) | The warehouse must not invent data; users decide whether to exclude these rows | 1,382 orders flagged | `build_facts.py` |
| **fact_review keeps the latest review per order** (by creation date, then answer time, then review_id) | Gives a clean, unique grain (`order_id`) that links to the order facts | 99,224 source reviews → 98,673 rows; the earlier reviews of 547 orders stay in the raw zone | `build_facts.py` |
| Orders with no items are **kept** in fact_order_fulfillment with `item_count = 0` and `order_value = 0` | No order may be lost from the fulfilment process | 775 orders | `build_facts.py` |
| The **date dimension's calendar** runs from 1 January of the earliest year to 31 December of the latest year found in any date column of the load | The calendar must cover every date a fact can reference, and grows with new data | 2016-01-01 to 2020-12-31 for load 2026-11-03 | `build_dims.py` |
| Customer location changes are kept as **SCD Type 2** versions; facts point to the version valid at purchase time | Sales are reported where the customer lived when they bought | 252 people with more than one version | `build_dims.py`, `build_facts.py` |
| A blank product category becomes **'unknown'**; a category with no English translation keeps its **Portuguese** name | Every product needs a category to group by | 610 unknown, 2 untranslated | `build_dims.py` |
| Misspelt source categories are **corrected** (`costruction` → `construction`, `fashio` → `fashion`, `confort` → `comfort`) | Consistent, readable labels | 4 categories | `build_dims.py` |
| Each zip prefix takes its **most frequent** city/state and the **mean** coordinates within Brazil's bounding box | The geolocation file has many rows per zip prefix, some with coordinates outside Brazil | 19,016 zip prefixes | `build_dims.py` |

---

## Engineering conventions

- **The raw zone is immutable.** Each delivery is a full snapshot under its own `load_date=` partition, so the curated zone can always be rebuilt from it.
- **One source of configuration.** Paths, database, memory and source tables live in `conf/olist.conf`. SQL receives them as Hive variables (`${hivevar:DB}`, `${hivevar:CURATED}`), Spark jobs through the environment, and Oozie through a generated `job.properties`.
- **Nothing hard-coded.** No row count, money total or year appears in any Spark job or SQL file; every figure is computed at run time.
- **Idempotent steps.** Re-running a load date replaces that date's output.
- **Completion flags.** A `_SUCCESS` file marks a complete raw load and a complete batch, and downstream steps wait for it.
- **Fail fast.** Shell scripts use `set -euo pipefail`; Spark jobs exit non-zero when a quality gate fails.
- **No secrets in Git.** The Kaggle token lives in `~/.kaggle/`, and `.gitignore` excludes tokens, data files and logs.

---

## Design decisions

| Decision | Reason |
|---|---|
| **Parquet + Hive external tables** | Columnar, compressed storage that both Spark and Hive read. Dropping a table never deletes data |
| **Surrogate keys + `-1` Unknown members** | Independence from source keys, stable joins, no rows lost to null keys |
| **Flattened geography hierarchy** (city → state → region in one dimension) | Simpler, faster queries than a snowflake, as Kimball recommends |
| **SCD Type 2 only on customer location** | The one attribute whose history changes business answers; the others are Type 1 |
| **Point-in-time key lookup at load time** | Facts store the key of the customer version valid at purchase, so queries stay simple key joins |
| **Partitioning the large facts by purchase year** | Queries filtered by year read only that year's folder |
| **Oozie SSH actions** instead of shell actions | A shell action needs an extra YARN container; on a 2.25 GB single-node YARN it would compete with the Spark job. SSH actions run the same tested scripts at no YARN cost |
| **Data-triggered coordinator** | A batch runs only when its input is complete, not merely because the clock says so |
| **Ambari-integrated versions** (Spark 2.0, Python 2.6, Hive 1.2) | Avoids version conflicts. Spark 2.0's limits are handled in code: empty CSV fields are converted to nulls, and multi-line reviews are parsed with a custom reader |

---

## Limitations

- **Single-node sandbox.** It runs as `root`, with permissive HDFS permissions and no Kerberos or Ranger. A production cluster would use service accounts, security and far more YARN memory.
- **Full batch loads.** Each load rebuilds every dimension and fact from the complete snapshot. That suits Olist's full-snapshot deliveries, but it isn't incremental.
- **One documented grain deviation.** `fact_review` keeps the latest review per order instead of every review. The raw zone keeps them all, so the fact can be rebuilt at review grain.
- **Historical data.** The dataset covers 2016–2018, so scheduling was demonstrated with a backfill run instead of live daily deliveries.

---

## Future Improvements

- [ ] **Streaming.** Spark Structured Streaming over a replay of order events, with checkpointing, for near-real-time monitoring alongside the batch warehouse.
- [ ] **Incremental batch loads.** Snapshot diffing, stable surrogate keys, SCD Type 2 merges, appends for transaction facts and partition rewrites for the accumulating snapshot.
- [ ] **Reference data files.** Move business mappings (state → region, status flags, weight and instalment bands) from code into versioned reference files.
- [ ] **BI layer.** Connect a BI tool to HiveServer2 for self-service analysis.

---

## Acknowledgements

- **Data:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), published on Kaggle under its own licence; see the dataset page for terms. The data isn't included in this repository.
- **Method:** Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit: The Definitive Guide to Dimensional Modeling*, 3rd edition (Wiley), chapters 1–3.
- **Platform:** Hortonworks Data Platform 2.5 sandbox and Apache Ambari.
