# Vehicle Sales Analytics

## Project Overview
This project focuses on analyzing vehicle sales data to identify business insights, sales trends, and manufacturer performance. It uses an end-to-end data pipeline to extract, store, process, transform, and visualize vehicle sales data.

## Technologies Used
- **Python** – Data extraction and processing
- **MySQL** – Initial data storage
- **AWS S3** – Cloud storage
- **Snowflake** – Data loading, cleaning, transformation, and analysis
- **Snowpipe** – Automated data ingestion
- **Streamlit** – Interactive dashboard

## Project Workflow
1. Downloaded the Vehicle Sales dataset from Kaggle.
2. Loaded the dataset into a MySQL database.
3. Used Python to extract data from MySQL and upload it to AWS S3.
4. Configured Snowpipe to load data from S3 into Snowflake.
5. Performed data cleaning and transformations in Snowflake.
6. Analyzed sales data using SQL to identify key business insights.
7. Developed an interactive Streamlit dashboard for visualization.

## Key Analysis
- Total vehicles sold and total revenue
- Average selling price and MMR
- Top manufacturers by sales volume
- State-wise vehicle sales
- Monthly and yearly sales trends
- Top-selling car models
- Revenue analysis by manufacturer and model
- Selling price comparison with MMR

## Dashboard
The Streamlit dashboard presents key performance indicators and visualizations to help understand vehicle sales trends and business performance.

## Dataset
[Kaggle – Vehicle Sales Data](https://www.kaggle.com/datasets/syedanwarafridi/vehicle-sales-data)

