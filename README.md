# Spotify Data Pipeline Project
This project implements a scalable data pipeline that extracts, transforms, and analyzes Spotify track data using AWS services, including AWS Lambda, AWS Glue, Amazon S3, AWS Athena, and Apache Airflow. The goal is to ingest Spotify track metadata, process it, and generate meaningful analytics for building interactive dashboards and insights.

## Project Overview

This pipeline automates the collection and processing of Spotify data to derive insights about songs, artists, albums, and user trends. It supports:

1. Data Extraction from Spotify’s API
2. Data Transformation using AWS Glue Spark jobs
3. Data Storage on Amazon S3
4. Data Querying with Amazon Athena
5. Workflow Automation via Apache Airflow

The processed data can be used to track song popularity trends, identify seasonal patterns, detect spikes, and more—all valuable for analytics and dashboard applications.

## Technologies Used

1. AWS Lambda – Serverless compute to fetch data from Spotify API
2. Amazon S3 – Cloud object storage for raw and processed data
3. AWS Glue – ETL service using Spark for data transformation
4. Amazon Athena – Serverless interactive query service using SQL
5. Apache Airflow – Workflow orchestration to manage dependencies
6. Python – Data processing and orchestration scripts

## Architecture

The architecture of this project follows a modern, serverless, event-driven data pipeline design optimized for scalability, fault tolerance, and observability. Below is a detailed breakdown of how each component is orchestrated to ensure efficient data processing from extraction to analysis.

![Spotify ETL Architecture](https://github.com/user-attachments/assets/481f6c3b-1999-4ff1-905b-e69b697be699)

### 📥 Data Ingestion Layer (AWS Lambda + Spotify API)

Lambda functions are triggered by Airflow workflows or scheduled events to fetch data from the Spotify Web API.

The data includes detailed metadata about tracks, albums, and artists, such as album names, release dates, external URLs, and popularity scores.

Authentication is handled securely using environment variables and IAM roles.

After fetching, the data is serialized in JSON format and uploaded to designated Amazon S3 buckets organized by data type and date.

<img width="884" height="424" alt="image" src="https://github.com/user-attachments/assets/1862d98e-2d28-4b6a-a50c-f3f7ab37ec12" />

### 💾 Data Storage Layer (Amazon S3)

Raw data is stored in structured directories partitioned by date to enable efficient retrieval and querying.

AWS Glue jobs process this raw data and write the transformed datasets to another S3 bucket in Parquet format, which is optimized for analytics.

Partitioning by date (partition_0) helps in faster querying and cost-effective storage.

S3 lifecycle policies and versioning are configured to archive or delete older datasets, ensuring data is retained for analysis while minimizing cost.

<img width="1262" height="319" alt="Screenshot 2025-09-10 232036" src="https://github.com/user-attachments/assets/bcacf6f2-332e-4039-89d6-54b0d87ff741" />

### 🔄 Data Transformation Layer (AWS Glue)

Glue ETL jobs orchestrate the transformation of raw JSON files into structured, query-ready datasets stored in Parquet format.
The transformation process includes:
Cleaning and validating incoming data (handling missing fields, correcting data types).

Enriching datasets by deriving metrics such as track popularity trends, artist frequency, and album release patterns.

Partitioning data by date to enhance performance.

Glue’s Spark engine (version 3.5) and Python 3 runtime are used to ensure compatibility and performance.

<img width="1263" height="695" alt="Screenshot 2025-09-10 232556" src="https://github.com/user-attachments/assets/718a2be7-5772-42e2-9fb2-ab78d8d9fc82" />

### 🔍 Data Querying Layer (Amazon Athena)

Athena enables interactive queries on the transformed datasets without infrastructure management.

Partitioned Parquet datasets are used to minimize data scanned during query execution.

Complex queries aggregate data across albums, artists, and songs to derive insights such as:

Most popular artists over time

Album release trends

Song duration and popularity distribution

User engagement by genre or artist


<img width="827" height="582" alt="Screenshot 2025-09-16 134730" src="https://github.com/user-attachments/assets/e569df4d-01b6-4b77-b2f9-1ac318a986f2" />

![WhatsApp Image 2025-08-20 at 21 20 22_e8dc781a](https://github.com/user-attachments/assets/39fa3850-0758-4aa2-aa89-996b3bf1614a)

### ⚙ Workflow Orchestration (Apache Airflow)

Airflow DAGs automate task dependencies and ensure that data flows in the correct sequence:

Trigger data extraction via Lambda.

Confirm data upload using S3 sensors.

Initiate Glue jobs for transformation.

Execute post-processing queries and send alerts as needed.

<img width="1277" height="725" alt="Screenshot 2025-09-10 231814" src="https://github.com/user-attachments/assets/6b7d629d-cf65-4c57-815d-b260bc05f88d" />

### 📊 Monitoring & Observability (AWS CloudWatch + Airflow Logs)

Glue jobs, Lambda functions, and Airflow workflows are integrated with CloudWatch for real-time monitoring, error tracking, and performance optimization.

Logs include detailed traceability for troubleshooting and SLA reporting.

### 🔐 Security & Access Management (IAM Roles and Policies)

Fine-grained IAM roles ensure that each service has only the permissions required for its operation.

Sensitive credentials are stored securely using AWS Secrets Manager.

S3 bucket policies enforce encryption and access restrictions.

### 📦 Scalability & Cost Optimization

Serverless architecture ensures resources are allocated dynamically, reducing idle capacity and operational costs.

Partitioned datasets in Athena and optimized file formats reduce query time and cost.

Automated data archiving policies further enhance cost-efficiency.

## Data Schema

### Album Table

| Column Name  | Data Type | Description |
|--------------|-----------|-------------|
| album_id     | string    | Unique album identifier |
| album_name   | string    | Album name |
| release_date | string    | Release date |
| total_tracks | bigint    | Number of tracks |
| url          | string    | Link to album |
| partition_0  | string    | Partition key |

### Artist Table

| Column Name  | Data Type | Description |
|--------------|-----------|-------------|
| artist_id    | string    | Unique artist identifier |
| artist_name  | string    | Artist name |
| external_url | string    | Link to artist profile |
| partition_0  | string    | Partition key |

### Songs Table

| Column Name | Data Type | Description |
|-------------|-----------|-------------|
| song_id     | string    | Unique song identifier |
| song_name   | string    | Song name |
| duration_ms | bigint    | Duration in ms |
| url         | string    | Song link |
| popularity  | bigint    | Popularity score |
| song_added  | string    | Date added |
| album_id    | string    | Linked album ID |
| artist_id   | string    | Linked artist ID |
| partition_0 | string    | Partition key |

![WhatsApp Image 2025-08-20 at 19 53 15_f31c18ed](https://github.com/user-attachments/assets/7b6ac441-8414-4993-aff6-04eb6f64ccdf)
![WhatsApp Image 2025-08-20 at 19 53 50_e505fe3d](https://github.com/user-attachments/assets/3c02f034-39bf-4300-b709-10ca3d3b5cdd)


After the data undergoes transformations, it is cleaned, structured, and optimized for analytical purposes. The resulting dataset is stored in a separate Amazon S3 bucket, which ensures that the data is accessible, scalable, and cost-efficient. This clean and well-organized data can be easily queried using AWS Athena, allowing data analysts and business users to explore, visualize, and extract insights in a serverless environment without the need for complex infrastructure setup.

Furthermore, this processed and refined dataset forms the backbone of advanced use cases. It can be utilized by cross-functional teams for various purposes such as:

1. Machine Learning – Teams can build and train models using this structured data, improving predictions, personalization, and automation.
2. Reporting – Business intelligence tools can generate dashboards and reports that drive informed decision-making based on reliable and up-to-date information.
3. Data Analytics – Analysts can perform deep dives into trends, patterns, and user behavior, enabling better customer experiences and strategic planning.

## Conclusion

This capability aligns with the core objective of data engineering, which is to collect, clean, and transform data into a form that is actionable, reliable, and easily accessible. By ensuring that data pipelines are robust and scalable, organizations empower teams to leverage data effectively, unlocking new opportunities for growth, innovation, and operational efficiency.
