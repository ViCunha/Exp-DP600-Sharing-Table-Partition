# Introduction

This document evaluates the behavior of Delta tables, partitioned Delta tables, and OneLake shortcuts in Microsoft Fabric. The workflow demonstrates how to create partitioned Delta data, register Delta tables, analyze partition structures, and compare shortcut behavior when sharing complete Delta tables versus partition-specific datasets across multiple Lakehouses.

# General Evaluation
⭐⭐⭐⭐☆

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

SELECT 

    MIN( [MetricDate] )
        AS [MinMetricDate]

    ,MAX( [MetricDate] )
        AS [MaxMetricDate]

    ,count(*)
FROM

    [dbo].[githubactivitybreakdownbyfeaturemetrics]


### Expected Result

* MinMetricDate | MaxMetricDate | R*cordCount |
|---------------|-----*---------*------------|
| 2026*02-15 | 2026-08*09 | 20947 |




- [ ] Create a notebook
- [ ] Add internal ShortCut pointing to the Lakehouse01
- [ ] Set and execute  the code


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

- [ ] Open the Lakehouse and click on the new delta table partitioned by year and month
- [ ] In the Delta table, click in File PReview
- [ ] Enter into the Year=2026 and Month=5


- [ ] Execute a Data Defitinition Language (DDL) into the Spark SQL query
CREATE TABLE dbo.GitHubActivityPartitioned (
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

- [ ] Execute a Data Manipulation Language (DML) into the Spark SQL query

INSERT INTO dbo.GitHubActivityPartitioned
SELECT *,
       YEAR(MetricDate),
       MONTH(MetricDate)
FROM dbo.githubactivitybreakdownbyfeaturemetrics


- [ ] Analyze the delta tables GitHubActivityPartitioned and githubactivitybreakdownbyfeaturemetricspartitionedbyyearmonthonly202605

- [ ] Create another Lakehouse
- [ ] Into the second Lakehouse, add shortcuts for both delta tables



<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/efadbce0-d36f-4d09-91e6-65d737e9f2ec" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/de095e22-8363-49fc-b4bc-1f432a373f87" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/d3630399-2666-4602-b550-093a1cc81633" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/2484db7d-a695-4500-9dc6-c17169d78e1e" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/50604e19-9ebd-47b6-9143-1e1733e09620" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/020311d5-90d4-435e-bd02-5cc5a14fc6ee" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/33071ffe-77f4-4357-a7f6-28cf31d662b8" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/f758f013-b707-4d56-ba22-a6ddaa206ed6" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/6e6b8530-5ee9-4938-b6d8-d95114154cb0" />

<img width="3839" height="2158" alt="image" src="https://github.com/user-attachments/assets/daffe7d9-4708-40c9-aafd-58272a371f27" />

<img width="3838" height="2159" alt="image" src="https://github.com/user-attachments/assets/731be5fa-5c7e-4780-86e5-b8b227c14a90" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/54d176ea-ed64-4b5f-a66e-7d05fb314db6" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/f4ba4549-c228-4285-b2fa-33fd2c411466" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/aa4eda9f-3b0a-4520-a8d2-796d620f6569" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/cd4f4337-abbe-48c8-a732-45ac086b3b27" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/b803afd0-b2de-434c-b792-a17baf8de0f2" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/4cedaec3-860e-47f5-b1ae-ff5c8e52246c" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/f9967a15-e3b4-48a3-b4b0-a427c053c55d" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/5451dcd7-ac4e-46f5-8f5e-5e2abcd0b29f" />


# Media

# Additional Information

# Reference
