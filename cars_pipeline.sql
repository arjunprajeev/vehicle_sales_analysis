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


-- sale date should be converted into proper format

SELECT * FROM CARS WHERE VIN = 'automatic';


select * from cars where model = 'jetta' limit 20 ;

SELECT *
FROM cars
WHERE vin = '3vwd17aj4fm201708';

SELECT *
FROM cars
WHERE vin = 'automatic';


-- check invalid vin
SELECT COUNT(*) AS INVALID_VIN_COUNT
FROM CARS
WHERE VIN IS NOT NULL
AND LENGTH(TRIM(VIN)) != 17;   -- 22 invlaid

-- invalid state values
SELECT STATE, COUNT(*) AS RECORD_COUNT
FROM CARS
WHERE STATE IS NOT NULL
GROUP BY STATE
ORDER BY RECORD_COUNT DESC;

SELECT SALEDATE
FROM CARS
WHERE TRY_TO_TIMESTAMP_TZ(SALEDATE) IS NULL
LIMIT 20;



SELECT
    VIN,
    STATE,
    COUNT(*) AS RECORD_COUNT
FROM CARS
WHERE LENGTH(TRIM(VIN)) != 17
   OR LENGTH(TRIM(STATE)) != 2
GROUP BY VIN, STATE
ORDER BY RECORD_COUNT DESC;


SELECT *
FROM CARS
WHERE VIN IS NULL
   OR LENGTH(TRIM(VIN)) != 17
   OR LENGTH(TRIM(STATE)) != 2;


   SELECT
    COUNT(*) AS TOTAL_AFFECTED,
    COUNT_IF(CONDITIONN IS NULL) AS MISSING_CONDITION,
    COUNT_IF(MMR IS NULL) AS MISSING_MMR,
    COUNT_IF(SALEDATE IS NULL) AS MISSING_SALEDATE
FROM CARS
WHERE VIN IS NULL
   OR LENGTH(TRIM(VIN)) != 17
   OR LENGTH(TRIM(STATE)) != 2;



SELECT
    TRIM,
    BODY,
    TRANSMISSION,
    VIN,
    STATE,
    CONDITIONN,
    ODOMETER,
    COLOR,
    INTERIOR,
    SELLER,
    MMR,
    SELLINGPRICE,
    SALEDATE
FROM CARS
WHERE VIN = 'automatic'
   OR LENGTH(TRIM(STATE)) = 17;


-- checking all the value changed columns
SELECT
    VIN,
    STATE,
    SELLINGPRICE,
    SALEDATE
FROM CARS
WHERE VIN = 'automatic'
   OR LENGTH(TRIM(STATE)) = 17;



--  recheckimg all affected records
SELECT
    TRIM,
    BODY,
    TRANSMISSION,
    VIN,
    STATE,
    CONDITIONN,
    ODOMETER,
    COLOR,
    INTERIOR,
    SELLER,
    MMR,
    SELLINGPRICE,
    SALEDATE
FROM CARS
WHERE VIN = 'automatic'
   OR LENGTH(TRIM(STATE)) = 17
ORDER BY YEAR, MAKE, MODEL;



--------------------------------------
-- creating new table by shifting the values for wrong columns and preserving the right one

CREATE OR REPLACE TABLE CAR_SALES_CLEAN AS

SELECT
    YEAR,
    MAKE,
    MODEL,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN TRIM || ', ' || BODY
        ELSE TRIM
    END AS TRIM,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN TRANSMISSION
        ELSE BODY
    END AS BODY,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN VIN
        ELSE TRANSMISSION
    END AS TRANSMISSION,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN STATE
        ELSE VIN
    END AS VIN,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN NULL
        ELSE STATE
    END AS STATE,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN ODOMETER
        ELSE CONDITIONN
    END AS CONDITIONN,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN COLOR
        ELSE ODOMETER
    END AS ODOMETER,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN INTERIOR
        ELSE COLOR
    END AS COLOR,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN SELLER
        ELSE INTERIOR
    END AS INTERIOR,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN NULL
        ELSE SELLER
    END AS SELLER,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN SELLINGPRICE
        ELSE MMR
    END AS MMR,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN SALEDATE
        ELSE SELLINGPRICE
    END AS SELLINGPRICE,

    CASE
        WHEN LENGTH(TRIM(STATE)) = 17
        THEN NULL
        ELSE SALEDATE
    END AS SALEDATE

FROM CARS;