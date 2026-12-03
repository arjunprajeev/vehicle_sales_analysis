import mysql.connector as m

connection = m.connect(
    host = "localhost",
    user = "root",
    password = "root",
    database = "carsales",
    allow_local_infile=True
)

# print(connection.is_connected())
if connection.is_connected():
    print("Connection established")
else:
    print("Connection failed")

c = connection.cursor() #this function helps to communicate with the database(python and sql)
query = "create table if not exists cars(year int,make	varchar(10),model varchar(30),trim varchar(30),body varchar(30), \
				  transmission varchar(30),vin varchar(30),state varchar(30),conditionn int,\
                  odometer int,color varchar(30),interior varchar(30),seller varchar(150),\
                  mmr decimal(10,2),sellingprice decimal(10,2), saledate varchar(100)\
)"

c.execute(query)
print("Table created successfully")

c.execute("show tables")
res = c.fetchall()
print(res)

file_path = r"D:\Expertzlab\snowflake\assignment\car_prices.csv"
query = f"""
LOAD DATA LOCAL INFILE '{file_path.replace("\\", "/")}'
INTO TABLE cars
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\\n'
IGNORE 1 ROWS;
"""

c.execute(query)
connection.commit()

c.execute("select * from cars limit 10")
res = c.fetchall()
for row in res:
    print(row)


