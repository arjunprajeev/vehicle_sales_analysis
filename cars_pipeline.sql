create database cars;
use cars;

create schema Car_Sales_SCHEMA;

CREATE or replace STORAGE INTEGRATION S3_SNOW_PIPE_CARS
TYPE = EXTERNAL_STAGE
STORAGE_PROVIDER = 'S3'
ENABLED = TRUE
STORAGE_AWS_ROLE_ARN =
'arn:aws:iam::343218205463:role/snowflake_assignment-s3-access'
STORAGE_ALLOWED_LOCATIONS =
('s3://carsales-databucket/');

desc storage integration S3_SNOW_PIPE_CARS;




SELECT SYSTEM$VALIDATE_STORAGE_INTEGRATION(
    'S3_SNOW_PIPE_CARS',
    's3://carsales-databucket/',
    'carsales.csv',
    'READ'
);

CREATE OR REPLACE STAGE SNOWPIPE_STAGE_CARS
URL = 's3://carsales-databucket/'
STORAGE_INTEGRATION = S3_SNOW_PIPE_CARS;

list @SNOWPIPE_STAGE_CARS;  
-- we needto upload the data in the file into table automatically
-- create a table that fit data

create or replace table cars(year int,make	varchar(10),model varchar(30),trim varchar(30),body varchar(30),
				  transmission varchar(30),vin varchar(30),state varchar(30),conditionn int,
                  odometer int,color varchar(30),interior varchar(30),seller varchar(150),
                  mmr decimal(10,2),sellingprice decimal(10,2), saledate varchar(100)
);

show tables;

-- create a file format

CREATE OR REPLACE FILE FORMAT CARS_CSV_FORMAT
TYPE = CSV
FIELD_DELIMITER = ','
PARSE_HEADER = TRUE
FIELD_OPTIONALLY_ENCLOSED_BY = '"'
NULL_IF = ('NULL', 'null', '');

-- create snowpipe

CREATE OR REPLACE PIPE CARS_PIPE
AUTO_INGEST = TRUE
AS
COPY INTO CARS
FROM @SNOWPIPE_STAGE_CARS
FILE_FORMAT = (
    FORMAT_NAME = 'CARS_CSV_FORMAT'
)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

select * from cars;
-- s3 provide event notification (on ny changes) this should be also known to snowflake
-- when notificattion comes to pipe it loads data
desc pipe CARS_PIPE;
-- add notification channel arn in sqs queue in event notification in s3

select * from customers;
alter pipe CARS_PIPE refresh;
select * from cars limit 10;

-------------------------------------------cleaning-----------------------------------------

SELECT COUNT(*) AS TOTAL_RECORDS
FROM CARS;

SELECT DISTINCT MAKE FROM CARS ORDER BY MAKE;   -- make 1st char upper apply initcap()

select distinct transmission from cars;         -- capitalize

select distinct body from cars;                 -- capitalize


SELECT
    COUNT(*) AS TOTAL_ROWS,
    COUNT_IF(YEAR IS NULL) AS MISSING_YEAR,
    COUNT_IF(MAKE IS NULL) AS MISSING_MAKE,
    COUNT_IF(MODEL IS NULL) AS MISSING_MODEL,
    COUNT_IF(TRIM IS NULL) AS MISSING_TRIM,
    COUNT_IF(BODY IS NULL) AS MISSING_BODY,
    COUNT_IF(TRANSMISSION IS NULL) AS MISSING_TRANSMISSION,
    COUNT_IF(VIN IS NULL) AS MISSING_VIN,
    COUNT_IF(STATE IS NULL) AS MISSING_STATE,
    COUNT_IF(CONDITIONN IS NULL) AS MISSING_CONDITION,
    COUNT_IF(ODOMETER IS NULL) AS MISSING_ODOMETER,
    COUNT_IF(COLOR IS NULL) AS MISSING_COLOR,
    COUNT_IF(INTERIOR IS NULL) AS MISSING_INTERIOR,
    COUNT_IF(SELLER IS NULL) AS MISSING_SELLER,
    COUNT_IF(MMR IS NULL) AS MISSING_MMR,
    COUNT_IF(SELLINGPRICE IS NULL) AS MISSING_SELLINGPRICE,
    COUNT_IF(SALEDATE IS NULL) AS MISSING_SALEDATE
FROM CARS;

SELECT
    VIN,
    COUNT(*) AS DUPLICATE_COUNT
FROM CARS
WHERE VIN IS NOT NULL
GROUP BY VIN
HAVING COUNT(*) > 1
ORDER BY DUPLICATE_COUNT DESC;

SELECT
    YEAR, MAKE, MODEL, VIN, SELLINGPRICE, SALEDATE,
    COUNT(*) AS DUPLICATE_COUNT
FROM CARS
GROUP BY
    YEAR, MAKE, MODEL, VIN, SELLINGPRICE, SALEDATE
HAVING COUNT(*) > 1;

SELECT * FROM CARS WHERE ODOMETER < 0;     -- no records

select * from cars where mmr < 0 or sellingprice < 0;  -- no records
