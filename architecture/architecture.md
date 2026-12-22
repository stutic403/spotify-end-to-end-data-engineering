
# Spotify Data Engineering Architecture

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

    style A fill:#DCEBFA,stroke:#3973AC
    style B fill:#DCEBFA,stroke:#3973AC
    style D fill:#FCE8CC,stroke:#C58A35
    style E fill:#F5D9D9,stroke:#B45B5B
    style F fill:#DCEEDC,stroke:#4D9650
    style G fill:#DCEEDC,stroke:#4D9650
```
