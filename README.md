# Spotify End-to-End Data Engineering Project

An end-to-end data engineering project built using Microsoft Azure, Azure Data Factory, Azure Databricks, PySpark, and Delta Lake.

## Project Overview

This project demonstrates an end-to-end data pipeline that ingests Spotify-related data, processes it through multiple transformation layers, and prepares analytical datasets.

The solution combines Azure Data Factory for data ingestion and orchestration with Azure Databricks for distributed data processing and analytics.

## Architecture

**Technologies used:**
- Azure Data Factory (ADF)
- Azure Data Lake Storage Gen2
- Azure SQL Database
- Azure Databricks
- Apache Spark / PySpark
- Delta Lake
- Databricks Asset Bundles
- Python

## Repository Structure

```text
spotify-end-to-end-data-engineering/
│
├── azure-data-factory/
│   ├── dataset/
│   ├── factory/
│   ├── linkedService/
│   └── pipeline/
│
├── databricks/
│   ├── resources/
│   ├── src/
│   ├── utils/
│   ├── databricks.yml
│   └── pyproject.toml
│
├── architecture/
├── docs/
└── README.md
```

## Azure Data Factory

ADF is used for:
- Connecting to Azure SQL Database and Azure Data Lake Storage Gen2.
- Parameterized and dynamic dataset configurations.
- Incremental data ingestion.
- Pipeline orchestration and execution.

## Azure Databricks

Databricks is used for:
- Distributed data processing using PySpark.
- Bronze, Silver, and Gold data transformation layers.
- Dimensional modeling.
- Building analytical fact and dimension tables.
- Managing pipeline and job configurations using Databricks Asset Bundles.

## Data Processing Layers

| Layer | Purpose |
|---|---|
| Bronze | Raw ingested data |
| Silver | Cleaned and transformed data |
| Gold | Curated analytical datasets |

## Getting Started

1. Clone this repository.
2. Configure the Azure Data Factory linked services with your own Azure resources and credentials.
3. Configure the Databricks workspace details and deployment variables in `databricks/databricks.yml`.
4. Set up the required Azure storage permissions and Unity Catalog configuration.
5. Deploy and execute the ADF pipelines and Databricks workloads.

## Security

No actual passwords, access keys, or authentication tokens should be committed to this repository. Configure credentials securely in your own Azure environment.

## Note

This repository is maintained as a data engineering portfolio project. Azure resource names, workspace settings, and authentication configurations may need to be adapted before deployment.