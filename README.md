# Introduction

# General Evaluation
⭐☆☆☆☆

# Key Aspect

# Architecture & Environment

# Workflow

Activity: Xyz
- [ ] Open Microsoft Fabric Platform
- [ ] Make login

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/1635e18a-8c53-4113-a353-e87bb3a16d49" />


Activity: 
- [ ] Create a new workpace
- [ ] Create a new Lakehouse
- [ ] Upload a new file into the Lakehouse
- [ ] Convert the uploaded file into Delta table
- [ ] Execute the Query


SELECT 

    MIN( [MetricDate] )
        AS [MinMetricDate]

    ,MAX( [MetricDate] )
        AS [MaxMetricDate]

    ,count(*)

FROM

    [dbo].[githubactivitybreakdownbyfeaturemetrics]


MinMetricDate	MaxMetricDate	untitled3
2026-02-15	2026-08-09	20947



- [ ] Create a notebook
- [ ] Add internal ShortCut pointing to the Lakehouse01
- [ ] Set and execute  the code

df = spark.sql("SELECT *, YEAR(MetricDate) AS MetricDateYear, MONTH(MetricDate) AS MetricDateMonth FROM New_Lakehouse_01.dbo.githubactivitybreakdownbyfeaturemetrics")
display(df)

df.write.format("delta").partitionBy("MetricDateYear", "MetricDateMonth").save("Files/githubactivitybreakdownbyfeaturemetricsPartitionedByYearMonth")  

- [ ] Open the Lakehouse and click on the new delta table partitioned by year and month
- [ ] In the Delta table, click in File PReview
- [ ] Enter into the Year=2026 and Month=5
- [ ] Create another Lakehouse
- [ ] Into the second Lakehouse, add a shortcut to the Delta table for a especific partition
- [ ] Execute a Data Query Language (DQL) to group and count all records by date

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/58d19c1a-7774-4e43-9505-4a05645174f8" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/1e781505-3694-47d3-970d-87b9241f49a5" />

<img width="1919" height="1079" alt="image" src="https://github.com/user-attachments/assets/727f85d6-1667-424d-8c46-818291708066" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/389564ee-cd54-4218-a994-e85f9aec4687" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/d999148a-def1-40a3-8df0-8341a874d185" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/2eb8a145-7930-4915-8fee-ff16cf2048d7" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/0a07c563-df8f-4f57-a305-2158b7c0f4b7" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/8ab0a9a2-41cc-4cbd-94cc-45b23021533d" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/09f0e40f-2dc4-4eab-8bfe-024b280c76f6" />

<img width="3839" height="2159" alt="image" src="https://github.com/user-attachments/assets/a3738e47-9895-45c2-8e99-0d7fc302fee6" />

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




# Media

# Additional Information

# Reference
