-- Create ecommerce database
CREATE DATABASE IF NOT EXISTS ecommerce_db;

-- Create customers raw table
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.customers (
    customer_id INT,
    customer_name STRING,
    city STRING,
    signup_date DATE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://ecommerce-data-lake-01/raw/customers/'
TBLPROPERTIES ('skip.header.line.count'='1');


-- Create orders raw table
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.orders (
    order_id INT,
    customer_id INT,
    product_id INT,
    order_amount INT,
    order_date DATE,
    status STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://ecommerce-data-lake-01/raw/orders/'
TBLPROPERTIES ('skip.header.line.count'='1');


-- Create products raw table
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.products (
    product_id INT,
    product_name STRING,
    category STRING,
    product_price INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://ecommerce-data-lake-01/raw/products/'
TBLPROPERTIES ('skip.header.line.count'='1');
