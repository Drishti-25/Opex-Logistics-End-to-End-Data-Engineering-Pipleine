<div align="center">

# 🚚 Opex Logistics: End-to-End Data Platform on Microsoft Fabric

**From a slow, hard-to-query ERP to trusted Power BI carrier scorecards, using a Bronze → Silver → Gold medallion Lakehouse.**

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-117865?style=for-the-badge&logo=microsoft&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![SQL](https://img.shields.io/badge/T--SQL%20%7C%20Spark%20SQL-4479A1?style=for-the-badge&logo=databricks&logoColor=white)

</div>

> **Note:** The company (Opex Logistics Group) and all data are **fictional and synthetic**. The architecture, pipelines, transformations and data-quality work are my own implementation.

---

## 📌 Table of Contents
- [The Business Problem](#-the-business-problem)
- [The Solution](#-the-solution)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Key Engineering Highlights](#-key-engineering-highlights)
- [Data Quality Framework](#-data-quality-framework)
- [Gold Layer: Star Schema](#-gold-layer-star-schema)
- [Validation & Results](#-validation--results)
- [Power BI Dashboard](#-power-bi-dashboard)
- [Repository Structure](#-repository-structure)
- [How to Run](#-how-to-run)
- [What I Learned](#-what-i-learned)
- [Connect With Me](#-connect-with-me)

---

## 🎯 The Business Problem

Opex Logistics ships millions of freight shipments a year, but its analytics were stuck:

- Shipment data lived in a **transactional ERP** built for fast writes, so even a simple on-time-delivery metric needed 7+ joins.
- Carrier SLA targets, lane mappings and fuel surcharge rates were scattered across **CSV and Excel files**, so teams reported different on-time numbers for the same carrier.
- Analysts spent most of their week writing SQL joins, and leadership saw **stale data**.
- Hard constraint: **analytics must never touch the live ERP.**

## 💡 The Solution

I built a **medallion-architecture Lakehouse on Microsoft Fabric** that copies data out of the source system once, refines it in three layers, and serves it to Power BI through a governed star schema.

| Layer | Job | Fabric tool | What it holds |
|---|---|---|---|
| 🥉 **Bronze** | Keep | Data Pipeline (Copy activity) | Untouched copy of every source, append-only |
| 🥈 **Silver** | Clean | PySpark notebook | Typed, de-duplicated, validated, enriched data + a rejects table |
| 🥇 **Gold** | Serve | PySpark notebook | Star schema: 1 fact + 4 dimensions |
| 📊 **Semantic model** | Define | Direct Lake | DAX measures on Gold tables |
| 📈 **Report** | Show | Power BI | Carrier scorecard dashboards |

---

## 🏗 Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        A1[(Fabric SQL DB<br/>dbo.shipments<br/>ERP stand-in)]
        A2[CSV files<br/>carriers · customers · routes<br/>lanes · SLA · fuel rates]
    end

    subgraph ING["Ingestion · Data Pipelines"]
        B1[Batch load<br/>Lookup → ForEach → Copy<br/>metadata-driven]
        B2[Incremental load<br/>Lookup watermark → Copy]
        B3[Master pipeline<br/>Notebook → Wait → Invoke]
    end

    subgraph LH["Lakehouse · Delta tables"]
        C1[(🥉 Bronze<br/>raw, append-only)]
        C2[(🥈 Silver<br/>clean + enriched<br/>+ rejects)]
        C3[(🥇 Gold<br/>star schema)]
    end

    D[Direct Lake<br/>Semantic Model<br/>DAX]
    E[Power BI<br/>Carrier Scorecards]

    A1 --> B1 --> C1
    A1 --> B2 --> C1
    B3 -.orchestrates.-> B2
    A2 --> C1
    C1 -->|PySpark| C2 -->|PySpark| C3 --> D --> E
```

<!-- Add after exporting: ![Architecture](docs/images/architecture.png) -->

### Pipelines in Fabric

| Batch load (metadata-driven) | Incremental load (watermark) |
|---|---|
| ![Batch](docs/images/pipeline_batch_loading.png) | ![Incremental](docs/images/pipeline_incremental.png) |

**Master orchestration:** `Notebook → Wait → Invoke pipeline` inside a sequential ForEach

![Master](docs/images/pipeline_master_incremental.png)

---

## 🛠 Tech Stack

| Category | Tools |
|---|---|
| **Platform** | Microsoft Fabric (Lakehouse, Data Pipelines, Notebooks, SQL database, SQL analytics endpoint) |
| **Storage format** | Delta Lake / Parquet on OneLake |
| **Languages** | PySpark (Python), Spark SQL, T-SQL, DAX |
| **Orchestration** | Fabric Data Factory: Lookup, ForEach, Copy, Wait, Invoke Pipeline, Notebook activities |
| **Modelling** | Star schema (Kimball), surrogate keys, Direct Lake semantic model |
| **BI** | Power BI |
| **Version control** | Git / GitHub |

---

## ⚙️ Key Engineering Highlights

**1. Metadata-driven batch loading**
The 5,000-row history is loaded as four independent 1,250-row slices defined in a **control table** (`TaskID`, `FilterQuery`, `DestinationTable`, `CopyEnable`). The pipeline never changes: adding a batch means inserting a row, and a failed batch can be re-run alone by flipping `CopyEnable`.

**2. Incremental load with a watermark**
A Lookup reads `MAX(shipment_id)` from Bronze, and the Copy activity pulls only rows with a larger ID. No separate watermark table to keep in sync, and an empty run copies 0 rows cleanly.

**3. Idempotent by design**
Re-running any load never creates duplicates: `NOT IN` guard in the source loader, a `p_full_reload` switch for clean rebuilds, and verified `COUNT(*) = COUNT(DISTINCT shipment_id)` after every run.

**4. Silver-layer validation with a rejects table**
Bad records are not silently dropped. Each is tagged with a reason and written to `shipments_rejects`:
`NULL_SHIPMENT_ID` · `INVALID_WEIGHT` · `NULL_REVENUE` · `VOID_SHIPMENT` · `DELIVERED_BEFORE_SHIPPED`

**5. Robust date handling**
Dates arrive in mixed formats (`yyyy-MM-dd`, `dd-MM-yyyy HH:mm`, ...). A `try_to_timestamp` coalesce chain accepts all of them and turns bad text into `NULL` instead of failing the job.

**6. Join safety**
A helper function drops duplicate columns before every join and the notebook asserts **row count before join = row count after join**, so no dimension can silently fan out the fact table.

**7. PII protection**
Customers are exposed only through a **SHA-256 surrogate key (`CustomerKey`)**. Names and contact details never reach Silver or Gold.

**8. Lineage**
Every Silver and Gold row carries `IngestionDate` and `SourceFile`, so any number on a dashboard can be traced back to its origin.

**9. Business logic in the pipeline, not in Excel**
`IsOnTime` is calculated once in Silver (`actual_delivery <= estimated_delivery`, `NULL` if not yet delivered) so every report uses the same definition. Carrier SLA thresholds and penalties come from governed tables.

---

## 🧹 Data Quality Framework

Before building any pipeline, the source files were profiled column by column. Every fix is a **named rule**, and every changed value is logged (old value → new value → rule).

| Rule | Problem found | Fix |
|---|---|---|
| R1 | Blank `shipment_id` | Rebuilt from row position (`SHP` + sequence) |
| R2 | Blank `estimated_delivery` | Ship date + route's `estimated_transit_days` |
| R3 | Delivered with no `actual_delivery` | Imputed from ETA and flagged |
| R4 | `weight_kg = -1` placeholder | Median weight by freight type, flagged |
| R5 | Revenue wrong after R4 | Recalculated from the revenue formula |
| R6 | Delayed shipment, no reason | Set to `Not Recorded` |
| R7 | Port codes contradict the route | Derived from the route's cities |
| R8 | Dates stored as `dd-mm-yyyy` text | Converted to ISO `yyyy-MM-dd` |

Key finding: `freight_revenue = ROUND(weight_kg × quantity × freight_rate / 100, 2)` holds for every valid row, so all reconciliations use this formula.

Full details: [`docs/data_quality_rules.md`](docs/data_quality_rules.md)

---

## ⭐ Gold Layer: Star Schema

```mermaid
erDiagram
    fact_shipments }o--|| dim_carrier  : carrier_id
    fact_shipments }o--|| dim_customer : CustomerKey
    fact_shipments }o--|| dim_route    : route_id
    fact_shipments }o--|| dim_date     : shipment_date

    fact_shipments {
        string shipment_id
        string carrier_id FK
        string CustomerKey FK
        string route_id FK
        timestamp shipment_date
        date estimated_delivery
        date actual_delivery
        double weight_kg
        double freight_revenue
        double fuel_surcharge_pct
        timestamp IngestionDate
    }
    dim_carrier {
        string carrier_id PK
        string carrier_name
        string carrier_tier
        string transport_mode
        double on_time_threshold_pct
        double penalty_per_breach_usd
    }
    dim_customer {
        string CustomerKey PK
        string sector
        string account_tier
        string customer_city
    }
    dim_route {
        string route_id PK
        string origin_city
        string destination_city
        double distance_miles
        string lane_type
    }
    dim_date {
        int DateKey PK
        date Date
        int Year
        int Quarter
        string MonthName
    }
```

![Semantic model](docs/images/semantic_model.png)

---

## ✅ Validation & Results

| Check | Expected | Result |
|---|---|---|
| Bronze history load (4 batches × 1,250) | 5,000 rows, 5,000 unique IDs | ✅ |
| Incremental run with nothing new | 0 rows copied | ✅ |
| After 2025 + 2026 increments | 5,653 rows, 5,653 unique IDs | ✅ |
| Re-run everything | Still 5,653 (idempotent) | ✅ |
| Revenue reconciliation (stored vs recalculated) | Variance = 0.00 | ✅ |
| Silver joins | Row count unchanged after all joins | ✅ |
| Delete Silver + Gold, re-run notebooks | Full history rebuilt, no duplicates | ✅ |

---

## 📊 Power BI Dashboard

> 🚧 **In progress.** Dashboard screenshots and the `.pbix` file will be added here.

Planned views: carrier on-time performance vs SLA · revenue and shipment trends · delay analysis · fuel surcharge impact · lane and route performance.

<!-- ![Dashboard](docs/images/dashboard_overview.png) -->

---

## 📁 Repository Structure

```
├── docs/                  # architecture, screenshots, data-quality rules, design decisions
├── sql/                   # source tables, control table, batch definitions, validation queries
├── notebooks/             # add-new-shipments, bronze→silver, silver→gold (PySpark)
├── pipelines/             # Fabric pipeline definitions (batch, incremental, master)
├── powerbi/               # DAX measures, report file, screenshots
└── data/                  # data dictionary (+ sample data if allowed)
```

---

## ▶️ How to Run

1. **Create a Fabric workspace** (trial capacity works) with a SQL database and a Lakehouse (schemas enabled). Create the `Opex_Bronze`, `Opex_Silver` and `Opex_Gold` schemas.
2. **Create source tables:** run `sql/01_create_source_tables.sql` and `sql/02_create_control_table.sql` in the SQL database, then `sql/03_insert_batch_definitions.sql`.
3. **Load the source CSVs** into the SQL database and Lakehouse (see `data/README.md`).
4. **Batch load:** run the batch pipeline (set ForEach to *Sequential* on the first run).
5. **Incremental load:** run the master pipeline to replay the 2025 and 2026 increments.
6. **Transform:** run `02_bronze_to_silver.py`, then `03_silver_to_gold.py`.
7. **Validate** with `sql/04_validation_queries.sql`.
8. **Connect Power BI** to the Direct Lake semantic model.

---

## 🧠 What I Learned

- Designing **idempotent** pipelines is harder than designing ones that merely work. Every load path needs a duplicate guard.
- Data quality should be **rule-based and logged**, not hand-edited, so every correction can be explained and audited.
- A control table turns a pipeline from code you edit into configuration you manage.
- Silent join fan-out is one of the most common causes of wrong BI numbers, so I assert row counts after every join.
- A Fabric SQL analytics endpoint can lag behind notebook writes, which is why the master pipeline includes a Wait step.

---

## 🤝 Connect With Me

**<Your Name>**: Aspiring Data Engineer
[LinkedIn](<your-linkedin-url>) · [Email](mailto:<your-email>) · [Portfolio](<optional>)

⭐ If you found this project useful, please star the repo!
