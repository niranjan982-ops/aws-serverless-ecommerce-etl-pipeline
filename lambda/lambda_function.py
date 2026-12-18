import boto3
import time
import uuid

athena = boto3.client("athena")
glue = boto3.client("glue")

DATABASE = "ecommerce_db"
BUCKET = "s3://ecommerce-data-lake-01"
OUTPUT = f"{BUCKET}/athena-results/"


def run_query(sql, context):
    response = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": OUTPUT},
        WorkGroup="primary"
    )

    query_id = response["QueryExecutionId"]

    while True:
        result = athena.get_query_execution(
            QueryExecutionId=query_id
        )

        status = result["QueryExecution"]["Status"]
        state = status["State"]

        if state == "SUCCEEDED":
            print(f"Query successful: {query_id}")
            return query_id

        if state in ["FAILED", "CANCELLED"]:
            raise RuntimeError(
                status.get("StateChangeReason", state)
            )

        if context.get_remaining_time_in_millis() < 15000:
            athena.stop_query_execution(
                QueryExecutionId=query_id
            )
            raise TimeoutError("Pipeline time limit reached")

        time.sleep(2)


def export_table(table, sql, location, context):
    metadata = glue.get_table(
        DatabaseName=DATABASE,
        Name=table
    )["Table"]

    columns = metadata["StorageDescriptor"]["Columns"]

    expressions = []

    for column in columns:
        name = column["Name"]
        dtype = column["Type"]

        if dtype == "string":
            dtype = "varchar"
        elif dtype == "int":
            dtype = "integer"
        elif dtype == "float":
            dtype = "real"

        expressions.append(
            f'CAST("{name}" AS {dtype}) AS "{name}"'
        )

    projection = ", ".join(expressions)

    query = f"""
        UNLOAD (
            SELECT {projection}
            FROM ({sql}) AS dataset
        )
        TO '{location}'
        WITH (
            format = 'PARQUET',
            compression = 'SNAPPY'
        )
    """

    run_query(query, context)
    print(f"Exported {table} to {location}")


def lambda_handler(event, context):

    run_id = uuid.uuid4().hex

    processed_sql = """
        SELECT
            o.order_id,
            o.customer_id,
            c.customer_name,
            c.city,
            CAST(c.signup_date AS DATE) AS signup_date,
            o.product_id,
            p.product_name,
            p.category,
            p.price AS product_price,
            o.order_amount,
            CAST(o.order_date AS DATE) AS order_date,
            o.status
        FROM orders o
        JOIN customers c
            ON o.customer_id = c.customer_id
        JOIN products p
            ON o.product_id = p.product_id
    """

    completed = f"""
        SELECT *
        FROM ({processed_sql}) AS joined_data
        WHERE status = 'COMPLETED'
    """

    datasets = {
        "processed_orders": processed_sql,

        "city_sales": f"""
            SELECT
                city,
                COUNT(*) AS total_orders,
                COUNT(DISTINCT customer_id) AS total_customers,
                SUM(order_amount) AS total_revenue,
                AVG(order_amount) AS avg_order_value
            FROM ({completed}) AS data
            GROUP BY city
        """,

        "product_sales": f"""
            SELECT
                product_id,
                product_name,
                category,
                COUNT(*) AS total_orders,
                SUM(order_amount) AS total_revenue,
                AVG(order_amount) AS avg_order_value
            FROM ({completed}) AS data
            GROUP BY product_id, product_name, category
        """,

        "category_sales": f"""
            SELECT
                category,
                COUNT(*) AS total_orders,
                COUNT(DISTINCT product_id) AS total_products,
                SUM(order_amount) AS total_revenue,
                AVG(order_amount) AS avg_order_value
            FROM ({completed}) AS data
            GROUP BY category
        """,

        "customer_spending": f"""
            SELECT
                customer_id,
                customer_name,
                city,
                COUNT(*) AS total_orders,
                SUM(order_amount) AS total_spending,
                AVG(order_amount) AS avg_order_value
            FROM ({completed}) AS data
            GROUP BY customer_id, customer_name, city
        """,

        "daily_sales": f"""
            SELECT
                order_date AS sales_date,
                COUNT(*) AS total_orders,
                COUNT(DISTINCT customer_id) AS total_customers,
                SUM(order_amount) AS total_revenue,
                AVG(order_amount) AS avg_order_value
            FROM ({completed}) AS data
            GROUP BY order_date
        """
    }

    locations = {}

    # Phase 1: Generate all new datasets
    for table, sql in datasets.items():

        if table == "processed_orders":
            location = (
                f"{BUCKET}/processed/runs/{run_id}/orders/"
            )
        else:
            location = (
                f"{BUCKET}/curated/runs/{run_id}/{table}/"
            )

        export_table(table, sql, location, context)
        locations[table] = location

    # Phase 2: Update existing Athena table locations
    for table, location in locations.items():

        run_query(
            f"ALTER TABLE {DATABASE}.{table} "
            f"SET LOCATION '{location}'",
            context
        )

        print(f"Updated table: {table}")

    return {
        "statusCode": 200,
        "message": "ETL pipeline completed successfully",
        "run_id": run_id,
        "tables_updated": list(locations.keys()),
        "total_tables_updated": len(locations)
    }
