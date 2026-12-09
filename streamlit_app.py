import streamlit as st 
import pandas as pd 
from snowflake.snowpark.context import get_active_session 

session = get_active_session()
df = session.table("CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN").to_pandas()
st.title("Car Sales Analysis Dashboard")

st.write("Explore vehicle sales performance and pricing insights.")

# Calculate KPIs
total_vehicles = len(df)

total_revenue = df["SELLINGPRICE"].sum()

avg_selling_price = df["SELLINGPRICE"].mean()

avg_mmr = df["MMR"].mean()

avg_price_difference = (df["MMR"] - df["SELLINGPRICE"]).mean()

# Display KPI metrics
st.subheader("Sales Performance")

col1, col2  = st.columns(2)

col1.metric("Total Vehicles Sold", f"{total_vehicles:,}")

col2.metric("Total Revenue", f"${total_revenue:,.0f}")

col3, col4  = st.columns(2)
col3.metric("Avg Selling Price", f"${avg_selling_price:,.2f}")

col4.metric("Average MMR", f"${avg_mmr:,.2f}")

# col5.metric("Avg Price Difference", f"${avg_price_difference:,.2f}")




st.subheader("Top 10 Car Manufacturers by Sales Volume")

manufacturer_df = session.sql("""
    SELECT
        MAKE,
        COUNT(*) AS TOTAL_SALES
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    GROUP BY MAKE
    ORDER BY TOTAL_SALES DESC
    LIMIT 10
""").to_pandas()

st.bar_chart(
    manufacturer_df,
    x="MAKE",
    y="TOTAL_SALES",
    x_label="Manufacturer",
    y_label="Number of Vehicles Sold"
)



st.subheader("Most Popular Vehicle Body Types")

body_df = session.sql("""
    SELECT
        BODY,
        COUNT(*) AS TOTAL_VEHICLES
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    GROUP BY BODY
    ORDER BY TOTAL_VEHICLES DESC limit 5
""").to_pandas()

st.bar_chart(
    body_df,
    x="BODY",
    y="TOTAL_VEHICLES",
    x_label="Body Type",
    y_label="Number of Vehicles Sold"
)



st.subheader("Monthly Sales Trend: 2014 vs 2015")

monthly_df1 = session.sql("""
    SELECT
        DATE_TRUNC('MONTH', SALEDATE_CORRECTED) AS SALES_MONTH,
        COUNT(*) AS TOTAL_VEHICLES_SOLD
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    WHERE SALEDATE_CORRECTED IS NOT NULL
      AND YEAR(SALEDATE_CORRECTED) = 2014
    GROUP BY SALES_MONTH
    ORDER BY SALES_MONTH
""").to_pandas()

monthly_df2 = session.sql("""
    SELECT
        DATE_TRUNC('MONTH', SALEDATE_CORRECTED) AS SALES_MONTH,
        COUNT(*) AS TOTAL_VEHICLES_SOLD
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    WHERE SALEDATE_CORRECTED IS NOT NULL
      AND YEAR(SALEDATE_CORRECTED) = 2015
    GROUP BY SALES_MONTH
    ORDER BY SALES_MONTH
""").to_pandas()

col1, col2 = st.columns(2)

with col1:
    st.subheader("2014")
    st.line_chart(
        monthly_df1,
        x="SALES_MONTH",
        y="TOTAL_VEHICLES_SOLD",
        x_label="Month",
        y_label="Vehicles Sold"
    )

with col2:
    st.subheader("2015")
    st.line_chart(
        monthly_df2,
        x="SALES_MONTH",
        y="TOTAL_VEHICLES_SOLD",
        x_label="Month",
        y_label="Vehicles Sold"
    )

st.subheader("Top 10 Car Models by Sales")

model_df = session.sql("""
    SELECT
        MAKE,
        MODEL,
        COUNT(*) AS TOTAL_SALES
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    where make is not null
    GROUP BY MAKE, MODEL
    ORDER BY TOTAL_SALES DESC
    LIMIT 10
""").to_pandas()

model_df["CAR_MODEL"] = model_df["MAKE"] + " " + model_df["MODEL"]

st.bar_chart(
    model_df,
    x="CAR_MODEL",
    y="TOTAL_SALES"
)

state_df = session.sql("""
    SELECT
        STATE,
        COUNT(*) AS TOTAL_VEHICLES_SOLD
    FROM CARS.CAR_SALES_SCHEMA.CAR_SALES_CLEAN
    WHERE STATE IS NOT NULL
      AND STATE <> 'Unknown'
    GROUP BY STATE
    ORDER BY TOTAL_VEHICLES_SOLD DESC
    LIMIT 15
""").to_pandas()

st.subheader("State-wise Vehicle Sales")
st.bar_chart(
    state_df,
    x="STATE",
    y="TOTAL_VEHICLES_SOLD",
)