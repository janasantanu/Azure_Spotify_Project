# Azure Data Engineering Pipeline using Azure Databricks

##  Project Overview

This project demonstrates an end-to-end Azure Data Engineering pipeline that extracts data from Azure SQL Database, stores it in Azure Data Lake Storage Gen2 (Bronze Layer), performs data transformation using Azure Databricks, and stores the processed data as Delta Tables for analytics.

The project follows the Medallion Architecture (Bronze, Silver, Gold) to ensure scalable, reliable, and efficient data processing.

---

##  Architecture

Azure SQL Database
        │
        ▼
Azure Data Factory
        │
        ▼
Azure Data Lake Storage Gen2
(Bronze Layer)
        │
        ▼
Azure Databricks
(Data Cleaning & Transformation)
        │
        ▼
Silver Layer (Parquet)
        │
        ▼
Delta Tables
(Gold Layer)
        │
        ▼
Analytics / Reporting

---

##  Technologies Used

- Azure SQL Database
- Azure Data Factory
- Azure Data Lake Storage Gen2
- Azure Databricks
- PySpark
- Delta Lake
- Unity Catalog
- Azure IAM
- GitHub

---

##  Project Workflow

### Step 1: Data Extraction

- Source data is stored in Azure SQL Database.
- Azure Data Factory Copy Activity extracts the data.
- Data is loaded into Azure Data Lake Storage Gen2 as the Bronze Layer.

### Step 2: Bronze Layer

- Raw data is stored without modification.
- Used for historical backup and reprocessing.

### Step 3: Data Transformation

Using Azure Databricks:

- Remove duplicate records
- Handle null values
- Rename columns
- Data validation
- Business rule implementation

### Step 4: Silver Layer

- Cleaned and validated data is stored.

### Step 5: Gold Layer

- Business-ready Delta Tables are created.
- Optimized for reporting and analytics.
- Pipeline created to automate the Gold Layer processing.

---

## Project Structure

```
Azure_Data_Engineering_Project/
│
├── ADF/
│   ├── Pipeline.json
│
├── Databricks/
│   ├── Bronze_to_Silver.py
│   ├── Silver_to_Gold.py
│
├── SQL/
│   ├── DatabaseScripts.sql
│
├── Images/
│   ├── Architecture.png
│
└── README.md
```

---

##  Features

- End-to-End Data Pipeline
- Medallion Architecture
- Delta Lake Implementation
- Automated ETL Pipeline
- PySpark Transformations
- Scalable Cloud Architecture
- Data Quality Validation

---

##  Data Flow

```
Azure SQL Database
      │
      ▼
Azure Data Factory
      │
      ▼
ADLS Gen2 (Bronze)
      │
      ▼
Azure Databricks
      │
      ▼
Silver Layer
      │
      ▼
Gold Delta Tables
```


##  Author

**Santanu Jana**

M.Tech in Data Science & Analytics

Azure Data Engineering Enthusiast

GitHub: https://github.com/janasantanu
