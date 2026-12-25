# AWS Recipe Dashboard

A serverless data pipeline that pulls recipes from the Tasty API, cleans them with Spark, and charts them in a QuickSight dashboard. Everything runs on managed AWS services, so there are no servers to maintain.

![Python 3](https://img.shields.io/badge/Python-3-blue) ![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900) ![AWS Glue](https://img.shields.io/badge/AWS-Glue-8C4FFF) ![AWS Athena](https://img.shields.io/badge/AWS-Athena-8C4FFF) ![AWS QuickSight](https://img.shields.io/badge/AWS-QuickSight-8C4FFF) ![Spark PySpark](https://img.shields.io/badge/Spark-PySpark-E25A1C)

## How it works

```mermaid
flowchart LR
    A[Tasty API] --> B[AWS Lambda]
    B --> C[(S3: raw JSON)]
    C --> D[AWS Glue job]
    D --> E[(S3: cleaned data)]
    E --> F[Athena SQL]
    F --> G[QuickSight dashboard]
    G ~~~ P["&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;"]:::hidden
    classDef hidden fill:none,stroke:none,color:transparent
```

1. **Lambda** requests recipes and tags from the Tasty API and saves the raw JSON to S3.
2. **Glue** runs a PySpark job that unpacks the nested JSON, fills in missing values, and adds two columns: `has_video` and `is_long_prep` (over 60 minutes).
3. **Athena** queries the cleaned data with SQL through the Glue Data Catalog.
4. **QuickSight** turns the query results into charts.

## Dashboard

These screenshots use a small sample of 40 recipes.

**How long do recipes take?** More than half take 30 minutes or less.

<img src="https://github.com/user-attachments/assets/ef760a27-a572-4994-ba38-006add84fa0d" alt="Bar chart of recipes by prep time" width="700">

**How many recipes have a video?** 23 of the 40 do.

<img src="https://github.com/user-attachments/assets/499c7cc7-5fc8-41ce-87ed-4b7cb8290601" alt="Pie chart of recipes with and without a video" width="700">

**Which long recipes have a video to follow?**

<img src="https://github.com/user-attachments/assets/232fccb3-9f91-4f6d-8de8-6b0937c5ce5a" alt="Table of long recipes with video links" width="700">

## What's in this repo

| File | What it does |
|---|---|
| [TastyAPI AWS Lambda Python Script.py](TastyAPI%20AWS%20Lambda%20Python%20Script.py) | Fetches recipes and tags, and saves them to S3 |
| [Tasty Data AWS Glue Python Script.py](Tasty%20Data%20AWS%20Glue%20Python%20Script.py) | Cleans the raw data with PySpark |
| [Recipe Prep Time SQL Script.sql](Recipe%20Prep%20Time%20SQL%20Script.sql) | Counts recipes by prep time |
| [Recipes With Video vs Recipes Without Video SQL Script.sql](Recipes%20With%20Video%20vs%20Recipes%20Without%20Video%20SQL%20Script.sql) | Counts recipes with and without a video |
| [Top Long Prep Recipes SQL Script.sql](Top%20Long%20Prep%20Recipes%20SQL%20Script.sql) | Lists the longest recipes that have a video |

## Set it up

1. Get an API key for [Tasty on RapidAPI](https://rapidapi.com/apidojo/api/tasty), and put it in the Lambda script where it says `YOUR_RAPIDAPI_KEY`.
2. Create two S3 buckets, one for raw data and one for cleaned data, and update the bucket names in both Python scripts.
3. Create the Lambda function with a layer that includes `requests` and `pandas`, and give it permission to write to the raw bucket.
4. Create the Glue job from the Glue script, and add a `recipes` table to a Glue database named `tastydatacatalog`.
5. Run the SQL scripts in Athena, then connect QuickSight to Athena to build the charts.

## Tech stack

Python, PySpark, SQL, AWS (Lambda, S3, Glue, Athena, QuickSight), Tasty API
