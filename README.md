# Introduction

This document evaluates the behavior of Delta tables, partitioned Delta tables, and OneLake shortcuts in Microsoft Fabric. The workflow demonstrates how to create partitioned Delta data, register Delta tables, analyze partition structures, and compare shortcut behavior when sharing complete Delta tables versus partition-specific datasets across multiple Lakehouses.

# General Evaluation
⭐⭐⭐☆☆

# Key Aspect

- Creation of partitioned Delta datasets in the Lakehouse Files area.
- Creation of Delta tables using Spark SQL Data Definition Language (DDL).
- Population of Delta tables using Spark SQL Data Manipulation Language (DML).
- Analysis of Delta partition folder structures.
- Creation and validation of OneLake shortcuts.
- Comparison between:
  - Complete partitioned Delta datasets.
  - Filtered partition-specific Delta datasets.
- Investigation of partition visibility for Delta tables during shortcut creation.

# Architecture & Environment

## Components

- Microsoft Fabric
- Data Lakehouse
- Delta Lake
- Spark Notebook
- Spark SQL
- OneLake Shortcuts

## Objects

### Source Table

```text
dbo.githubactivitybreakdownbyfeaturemetrics
```

### Partitioned Delta Dataset

```text
Files/githubactivitybreakdownbyfeaturemetricsPartitionedByYearMonth
```

### Partition-Specific Delta Dataset

```text
Files/githubactivitybreakdownbyfeaturemetricsPartitionedByYearMonthOnly202605
```

### Partitioned Delta Table

```text
dbo.GitHubActivityPartitioned
```

## Partition Structure

```text
githubactivitybreakdownbyfeaturemetricsPartitionedByYearMonth
│
├── _delta_log
│
└── MetricDateYear=2026
    ├── MetricDateMonth=2
    ├── MetricDateMonth=3
    ├── MetricDateMonth=4
    ├── MetricDateMonth=5
    ├── MetricDateMonth=6
    ├── MetricDateMonth=7
    └── MetricDateMonth=8
```

# Workflow

## Activity 1: Create the Initial Fabric Environment

This activity creates the baseline environment and loads the source dataset into a Lakehouse.

### Create the Workspace and Lakehouse

- [X] Open Microsoft Fabric.
- [X] Authenticate to the Fabric environment.
- [X] Create a new workspace.
- [X] Create a new Lakehouse.
- [X] Upload the source dataset.
- [X] Convert the uploaded dataset into a Delta table.

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/1635e18a-8c53-4113-a353-e87bb3a16d49" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/58d19c1a-7774-4e43-9505-4a05645174f8" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/1e781505-3694-47d3-970d-87b9241f49a5" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/727f85d6-1667-424d-8c46-818291708066" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/389564ee-cd54-4218-a994-e85f9aec4687" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/d999148a-def1-40a3-8df0-8341a874d185" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/2eb8a145-7930-4915-8fee-ff16cf2048d7" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/0a07c563-df8f-4f57-a305-2158b7c0f4b7" />

### Validate the Source Dataset

- [X] Open the SQL Analytics Endpoint into the lakehouse
- [X] Execute the following SQL query:

```sql

SELECT

    MIN([MetricDate]) AS [MinMetricDate],

    MAX([MetricDate]) AS [MaxMetricDate],

    COUNT(*) AS [RecordCount]

FROM

    [dbo].[githubactivitybreakdownbyfeaturemetrics];
```

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/8ab0a9a2-41cc-4cbd-94cc-45b23021533d" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/09f0e40f-2dc4-4eab-8bfe-024b280c76f6" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/a3738e47-9895-45c2-8e99-0d7fc302fee6" />


### Expected Result

| MinMetricDate | MaxMetricDate | RecordCount |
|---------------|---------------|------------|
| 2026-02-15 | 2026-08-09 | 20947 |


## Activity 2: Create a Partitioned Delta Dataset

This activity creates a Delta dataset partitioned by year and month.

### Create the Notebook

- [X] Create a Spark notebook.
- [X] Execute the code below

```python

columnMetricDateYear = "MetricDateYear"

columnMetricDateMonth = "MetricDateMonth"

pathOfPartitionedDeltaParquetFileFull = f"Files/githubactivitybreakdownbyfeaturemetricsPartitionedByYearMonth"

pathOfPartitionedDeltaParquetFile202605 = f"{pathOfPartitionedDeltaParquetFileFull}/{columnMetricDateYear}=2026/{columnMetricDateMonth}=5"

pathOfPartitionedDeltaParquetTable202605 = f"{pathOfPartitionedDeltaParquetFileFull}Only202605"

##

statementSQL = f"SELECT *, YEAR(MetricDate) AS {columnMetricDateYear}, MONTH(MetricDate) AS {columnMetricDateMonth} FROM New_Lakehouse_01.dbo.githubactivitybreakdownbyfeaturemetrics"

df = spark.sql(statementSQL)

display(df.count())

##

df.write.mode("overwrite").format("delta").partitionBy(columnMetricDateYear, columnMetricDateMonth).save(pathOfPartitionedDeltaParquetFileFull)

df_parquetFile202605 = spark.read.parquet(pathOfPartitionedDeltaParquetFile202605)

df_parquetFile202605.write.mode("overwrite").format("delta").save(pathOfPartitionedDeltaParquetTable202605)

display(df_parquetFile202605.count())

```
- [X] Add an internal shortcut pointing to `New_Lakehouse_01`.
- [X] Navigate to the partitioned Delta dataset.
- [X] Open **File Preview**.
- [X] Navigate to:
  - `MetricDateYear=2026`
  - `MetricDateMonth=5`
 - [X] Confirm the existence of partition-specific Parquet files.

### Expected Result

A partitioned Delta dataset should be created with the following structure:

```text
MetricDateYear=2026
├── MetricDateMonth=2
├── MetricDateMonth=3
├── MetricDateMonth=4
├── MetricDateMonth=5
├── MetricDateMonth=6
├── MetricDateMonth=7
└── MetricDateMonth=8
```

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/efadbce0-d36f-4d09-91e6-65d737e9f2ec" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/de095e22-8363-49fc-b4bc-1f432a373f87" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/d3630399-2666-4602-b550-093a1cc81633" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/d331c42f-7d15-483b-ae45-9490f56168f1" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/50604e19-9ebd-47b6-9143-1e1733e09620" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/020311d5-90d4-435e-bd02-5cc5a14fc6ee" />


## Activity 3: Create a Partitioned Delta Table

This activity creates a Delta table using Spark SQL and registers partition metadata.

### Create the Delta Table

- [X] Open the Lakehouse
      
- [X] Execute the following DDL statement:

```sql
CREATE TABLE dbo.GitHubActivityPartitioned 
(
    
    PersonId STRING,

    MetricDate TIMESTAMP,

    Feature STRING,

    FeatureUsageCount INT,

    PeopleHistoricalId STRING,

    MetricDateYear INT,

    MetricDateMonth INT

)

USING DELTA

PARTITIONED BY (MetricDateYear, MetricDateMonth)
```
### Populate the Delta Table

- [X] Execute the following DML statement:

```sql

INSERT INTO 

  dbo.GitHubActivityPartitioned

SELECT 

  *,

  YEAR(MetricDate)
    AS MetricDateYear,

  MONTH(MetricDate)
    AS MetricDateMonth,

FROM 

  dbo.githubactivitybreakdownbyfeaturemetrics
```

### Validate the Delta Table

- [X] Confirm successful table creation.
- [X] Validate row counts.
- [X] Validate partition creation.
- [X] Compare partition metadata against the physical folder structure.

### Expected Result

A Delta table partitioned by:

```text
MetricDateYear
MetricDateMonth
```

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/52c04a20-f3c8-4868-9f74-4cdb387374f1" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/037f6b28-cfe2-4709-b56b-85715da9b12a" />

## Activity 4: Analyze Delta Table Behavior

This activity compares the behavior of complete and partition-specific Delta datasets.

### Analyze the Partitioned Delta Table

- [X] Analyze `GitHubActivityPartitioned`.
- [X] Review partition metadata.
- [X] Review file structure.
- [X] Review Delta log metadata.

### Analyze the Partition-Specific Delta Dataset

- [X] Analyze `githubactivitybreakdownbyfeaturemetricspartitionedbyyearmonthonly202605`.
- [X] Validate row counts.
- [X] Validate file structure.
- [X] Validate Delta metadata.

### Validation

- [X] Verify differences between catalog metadata and physical partition folders.
- [X] Compare Delta table behavior against partition-specific Delta datasets.
- [X] Document differences in shortcut visibility.

## Activity 5: Create a Second Lakehouse

This activity validates sharing capabilities through OneLake shortcuts.

### Create the Target Lakehouse

- [X] Create a second Lakehouse.

### Create OneLake Shortcuts

- [X] Add a shortcut to `GitHubActivityPartitioned`.
- [X] Add a shortcut to `githubactivitybreakdownbyfeaturemetricspartitionedbyyearmonthonly202605`.

### Validate Shortcut Behavior

- [X] Validate shortcut creation.
- [X] Validate table visibility.
- [X] Validate data accessibility.
- [X] Review partition visibility during shortcut creation.
- [X] Compare behavior between complete and partition-specific Delta datasets.

### Expected Result

Both Delta datasets should be accessible from the second Lakehouse using OneLake shortcuts.

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/33071ffe-77f4-4357-a7f6-28cf31d662b8" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/f758f013-b707-4d56-ba22-a6ddaa206ed6" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/6e6b8530-5ee9-4938-b6d8-d95114154cb0" />

<img width="3839" height="2158" alt="image" src="https://github.com/user-attachments/assets/daffe7d9-4708-40c9-aafd-58272a371f27" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/f4ba4549-c228-4285-b2fa-33fd2c411466" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/aa4eda9f-3b0a-4520-a8d2-796d620f6569" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/b803afd0-b2de-434c-b792-a17baf8de0f2" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/4cedaec3-860e-47f5-b1ae-ff5c8e52246c" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/c6412a13-c05a-434a-9a8a-d4e4ba736102" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/885c00d1-dba8-4a99-85ee-89e0c70d8e02" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/29ba3194-eccd-4095-bad4-4d9fdab351cd" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/f1c12faa-3c27-468c-b828-9fc9c7231d05" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/cf01778a-2517-4b2b-8394-98ca01164b4c" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/ba45d33a-6b36-4382-988e-c6e7fdec33b6" />


# Media

# Additional Information

## Observations

- Delta partition folders stored in **Files** represent physical storage partitions.
- Delta tables stored in **Tables** represent catalog-registered objects.
- Partition visibility during shortcut creation depends on how metadata is exposed in the Fabric catalog.
- Physical partition folders and catalog partitions may not be presented identically within Lakehouse Explorer.
- OneLake shortcuts can be used to share Delta datasets and Delta tables across Lakehouses.

# Reference

- [Referencing data to a Lakehouse using shortcuts - Microsoft Fabric | Microsoft Learn](https://learn.microsoft.com/fabric/data-engineering/lakehouse-shortcuts)
