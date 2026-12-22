# Spotify End-to-End Data Engineering Project

An end-to-end data engineering project built using **Microsoft Azure, Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, and Delta Lake**.

The project demonstrates data ingestion, incremental loading, distributed data processing, and dimensional data modeling through a Bronze–Silver–Gold architecture.

## Architecture

The solution uses Azure Data Factory for data ingestion and Azure Databricks for data transformation and analytical data modeling.

See the [Project Architecture](architecture/architecture.md) for the complete workflow.

```mermaid
flowchart TD
    A["Azure SQL Database"] --> B["Azure Data Factory"]
    B --> C["Incremental Ingestion Pipelines"]
    C --> D[("Azure Data Lake Storage Gen2<br/>Bronze Layer")]
    D --> E["Azure Databricks"]
    E --> F["Silver Layer<br/>PySpark Transformations"]
    F --> G["Gold Layer<br/>Lakeflow Spark Declarative Pipelines"]
    G --> H["DimDate"]
    G --> I["DimTrack"]
    G --> J["DimUser"]
    G --> K["FactStream"]
```

## Technology Stack

| Category | Technologies |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Ingestion | Azure Data Factory |
| Data Storage | Azure Data Lake Storage Gen2 |
| Source Database | Azure SQL Database |
| Data Processing | Azure Databricks, Apache Spark, PySpark |
| Data Format | Delta Lake |
| Pipeline Development | Lakeflow Spark Declarative Pipelines |
| Deployment | Databricks Asset Bundles |
| Programming | Python, SQL |
| Version Control | Git, GitHub |

## Project Components

### 1. Azure Data Factory

Azure Data Factory handles data ingestion from Azure SQL Database into Azure Data Lake Storage Gen2.

Key implementations:

- Parameterized and dynamic datasets.
- Incremental data ingestion pipelines.
- Metadata-driven ingestion logic.
- Pipeline orchestration and control flow.
- Reusable pipeline components.

ADF pipeline definitions are available in `azure-data-factory/`.

### 2. Azure Databricks

Azure Databricks handles data transformation and analytical modeling using PySpark and Lakeflow Spark Declarative Pipelines.

The processing follows a Medallion Architecture:

**Bronze Layer**
- Stores ingested source data in the data lake.

**Silver Layer**
- Applies data cleaning and transformation logic using PySpark.
- Prepares data for downstream analytical processing.

**Gold Layer**
- Uses Lakeflow Spark Declarative Pipelines.
- Builds analytical fact and dimension tables.

The Gold layer includes:

- `DimDate`
- `DimTrack`
- `DimUser`
- `FactStream`

Databricks source code and deployment configurations are available in `databricks/`.

## Repository Structure

```text
spotify-end-to-end-data-engineering/
│
├── azure-data-factory/
│   ├── dataset/
│   ├── factory/
│   ├── linkedService/
│   ├── pipeline/
│   ├── publish_config.json
│   └── README.md
│
├── databricks/
│   ├── resources/
│   ├── src/
│   ├── utils/
│   ├── databricks.yml
│   ├── pyproject.toml
│   └── README.md
│
├── architecture/
│   └── architecture.md
│
├── docs/
│
├── .gitignore
└── README.md
```

## Setup and Configuration

This repository contains project code and configuration templates. Deployment requires your own Azure resources and Databricks workspace.

1. Clone the repository.
2. Configure Azure SQL Database and Azure Data Lake Storage Gen2.
3. Configure ADF linked services with your own authentication details.
4. Configure the Databricks workspace and deployment variables in `databricks/databricks.yml`.
5. Set up the required storage permissions and Unity Catalog configuration.
6. Validate and deploy the Databricks Asset Bundle.
7. Configure and execute the ADF ingestion pipelines.
8. Execute the Silver transformations and Gold pipelines.

Refer to the respective project folders for component-specific configurations.

## Security

- Never commit actual passwords, access keys, tokens, or connection strings.
- Configure credentials securely within your Azure environment.
- Replace environment-specific resource names and workspace settings before deployment.

## Project Scope

This is a hands-on data engineering portfolio project demonstrating cloud-based ingestion, incremental processing, distributed transformations, and analytical data modeling using the Azure ecosystem.