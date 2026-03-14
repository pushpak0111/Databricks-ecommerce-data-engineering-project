# Databricks E-Commerce Data Engineering Pipeline

## 📌 Project Overview

This project demonstrates an **end-to-end data engineering pipeline** for an e-commerce dataset built using **Databricks, PySpark, and the Medallion Architecture (Bronze, Silver, Gold layers)**.

The pipeline ingests raw data, performs data cleaning and transformation, and creates analytical tables that can be used for **business intelligence and dashboard analytics**.

The goal of this project is to simulate a **real-world data engineering workflow** using scalable data processing techniques on Databricks.

---

## 🏗 Architecture

![Architecture](architecture/medallion_architecture.png)

This project follows the **Medallion Architecture**, a common pattern used in modern data engineering pipelines.

### Data Flow

```
Raw Data
   │
   ▼
Bronze Layer (Raw Ingestion)
   │
   ▼
Silver Layer (Cleaned & Transformed Data)
   │
   ▼
Gold Layer (Analytics Ready Tables)
   │
   ▼
Business Intelligence / SQL Analytics
```

---

## ⚙️ Tech Stack

* **Databricks**
* **Apache Spark / PySpark**
* **Delta Lake**
* **SQL**
* **Python**

---

## 📂 Project Structure

```
Databricks-ecommerce-data-engineering-project
│
├── 1_setup
│   └── Setup scripts for catalog, schemas, and initial configurations
│
├── 2_Medallion_Processing_Dim
│   ├── Bronze Dimension Processing
│   ├── Silver Dimension Transformation
│   └── Gold Dimension Tables
│
├── 3_Medallion_Processing_Fact
│   ├── Bronze Fact Processing
│   ├── Silver Fact Transformation
│   └── Gold Fact Tables
│
├── architecture
│   └── Data pipeline architecture diagram
│
├── screenshots
│   └── Databricks workspace, tables, and pipeline execution screenshots
│
└── README.md
```

---

## 🥉 Bronze Layer

The **Bronze layer** stores the raw ingested data from the source systems.

Key features:

* Raw ingestion of source datasets
* Minimal transformation
* Preserves original data structure
* Stored as Delta tables

Example tables:

* `brz_products`
* `brz_customers`
* `brz_order_items`
* `brz_category`

---

## 🥈 Silver Layer

The **Silver layer** performs data cleaning and transformations.

Key features:

* Data validation
* Data type corrections
* Removing duplicates
* Standardizing formats
* Joining and transforming datasets

Example tables:

* `slv_products`
* `slv_customers`
* `slv_order_items`
* `slv_category`

---

## 🥇 Gold Layer

The **Gold layer** contains **business-ready analytical tables** used for reporting and dashboards.

Key features:

* Aggregated datasets
* Dimension tables
* Fact tables
* Optimized for analytics queries

Example tables:

**Dimension Tables**

* `gld_dim_products`
* `gld_dim_customers`
* `gld_dim_date`

**Fact Tables**

* `gld_fact_order_items`

---

## 📸 Project Screenshots

### Databricks Catalog Structure

![Catalog Structure](screenshots/catalog_structure.png)

### Project Workspace

![Workspace](screenshots/project_workspace.png)

### Pipeline Execution

![Pipeline](screenshots/pipeline_execution.png)

---

## 🚀 Key Features

* Implementation of **Medallion Architecture**
* **End-to-end ETL pipeline**
* Distributed data processing using **PySpark**
* Delta Lake storage for reliability and performance
* Structured pipeline for **dimension and fact table processing**

---

## 🎯 Learning Outcomes

Through this project, the following data engineering concepts were implemented:

* Data pipeline design
* ETL workflows
* Delta Lake architecture
* Databricks workspace management
* Data transformation using PySpark
* Analytical data modeling

---

## 📈 Future Improvements

* Automate pipelines using **Databricks Jobs**
* Add **data quality validation**
* Integrate **Airflow for orchestration**
* Connect to **Power BI / Tableau dashboards**

---

## 👨‍💻 Author

**Pushpak Kore**

B.Tech Computer Science (AI & Data Analytics)
MIT ADT University, Pune

Interested in **Data Engineering, AI Systems, and Backend Development**

---
