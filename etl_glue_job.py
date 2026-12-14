
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ---------------------------------------------------------
# 1. JOB INITIALIZATION
# ---------------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ---------------------------------------------------------
# 2. PROJECT CONFIGURATION
# ---------------------------------------------------------

DATABASE = "retail_lake"

BUCKET = "<<YOUR-BUCKET-NAME>>"

SILVER_PATH = f"s3://{BUCKET}/silver/sales/"
GOLD_PATH = f"s3://{BUCKET}/gold/daily_sales/"
QUARANTINE_PATH = f"s3://{BUCKET}/quarantine/"


# ---------------------------------------------------------
# 3. READ SOURCE DATA FROM THE GLUE DATA CATALOG
# ---------------------------------------------------------

# Customers and products are reference datasets.
# Read them in full on every run.

customers_raw = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="raw_customers"
).toDF()

products_raw = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="raw_products"
).toDF()


# Orders and order items use job bookmarks.
# Keep these transformation_ctx values stable across runs.

orders_raw = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="raw_orders",
    transformation_ctx="orders_source"
).toDF()

items_raw = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name="raw_order_items",
    transformation_ctx="order_items_source"
).toDF()


# ---------------------------------------------------------
# 4. PREPARE REFERENCE DATASETS
# ---------------------------------------------------------

customers = customers_raw.select(
    F.col("customer_id").cast("string").alias("customer_id"),
    F.col("region").cast("string").alias("region")
).dropDuplicates(["customer_id"])

products = products_raw.select(
    F.col("product_id").cast("string").alias("product_id"),
    F.col("product_name").cast("string").alias("product_name"),
    F.col("category").cast("string").alias("category")
).dropDuplicates(["product_id"])


# ---------------------------------------------------------
# 5. VALIDATE ORDERS
# ---------------------------------------------------------

orders = orders_raw.withColumn(
    "order_date_parsed",
    F.to_date(F.col("order_date"), "yyyy-MM-dd")
)

customer_keys = customers.select(
    "customer_id"
).withColumn(
    "_customer_exists",
    F.lit(True)
)

orders_checked = orders.join(
    customer_keys,
    on="customer_id",
    how="left"
)

orders_checked = orders_checked.withColumn(
    "_reject_reason",
    F.when(F.col("order_id").isNull(), "missing_order_id")
     .when(F.col("customer_id").isNull(), "missing_customer_id")
     .when(F.col("_customer_exists").isNull(), "unknown_customer_id")
     .when(F.col("order_date_parsed").isNull(), "invalid_order_date")
)

orders_bad = orders_checked.filter(
    F.col("_reject_reason").isNotNull()
)

valid_orders = orders_checked.filter(
    F.col("_reject_reason").isNull()
).select(
    "order_id",
    "customer_id",
    F.col("order_date_parsed").alias("order_date"),
    "order_status"
).join(
    customers,
    on="customer_id",
    how="left"
)


# ---------------------------------------------------------
# 6. IDENTIFY DUPLICATE ORDER ITEMS
# ---------------------------------------------------------

item_window = Window.partitionBy(
    "order_item_id"
).orderBy(
    F.col("order_item_id")
)

items_numbered = items_raw.withColumn(
    "_row_number",
    F.row_number().over(item_window)
)

duplicate_items = items_numbered.filter(
    F.col("_row_number") > 1
).withColumn(
    "_reject_reason",
    F.lit("duplicate_order_item_id")
)

unique_items = items_numbered.filter(
    F.col("_row_number") == 1
).drop(
    "_row_number"
)


# ---------------------------------------------------------
# 7. CONVERT ORDER ITEM DATA TYPES
# ---------------------------------------------------------

items_typed = (
    unique_items
    .withColumn(
        "quantity_int",
        F.col("quantity").cast("integer")
    )
    .withColumn(
        "unit_price_decimal",
        F.col("unit_price").cast("decimal(12,2)")
    )
    .withColumn(
        "discount_decimal",
        F.col("discount_percent").cast("decimal(5,2)")
    )
)


# ---------------------------------------------------------
# 8. JOIN ITEMS WITH VALID ORDERS AND PRODUCTS
# ---------------------------------------------------------

joined_items = (
    items_typed.alias("i")
    .join(
        valid_orders.alias("o"),
        F.col("i.order_id") == F.col("o.order_id"),
        "left"
    )
    .join(
        products.alias("p"),
        F.col("i.product_id") == F.col("p.product_id"),
        "left"
    )
    .select(
        "i.*",
        F.col("o.order_date").alias("_order_date"),
        F.col("o.order_status").alias("_order_status"),
        F.col("o.customer_id").alias("_customer_id"),
        F.col("o.region").alias("_region"),
        F.col("p.product_name").alias("_product_name"),
        F.col("p.category").alias("_category")
    )
)


# ---------------------------------------------------------
# 9. VALIDATE ORDER ITEMS
# ---------------------------------------------------------

items_checked = joined_items.withColumn(
    "_reject_reason",
    F.when(F.col("order_item_id").isNull(), "missing_order_item_id")
     .when(F.col("order_id").isNull(), "missing_order_id")
     .when(F.col("_order_date").isNull(), "unknown_or_invalid_order")
     .when(F.col("product_id").isNull(), "missing_product_id")
     .when(F.col("_product_name").isNull(), "unknown_product_id")
     .when(F.col("quantity_int").isNull(), "invalid_quantity")
     .when(F.col("quantity_int") <= 0, "non_positive_quantity")
     .when(F.col("unit_price_decimal").isNull(), "invalid_unit_price")
     .when(F.col("unit_price_decimal") < 0, "negative_unit_price")
     .when(F.col("discount_decimal").isNull(), "invalid_discount")
     .when(
         (F.col("discount_decimal") < 0) |
         (F.col("discount_decimal") > 100),
         "discount_out_of_range"
     )
)

invalid_items = items_checked.filter(
    F.col("_reject_reason").isNotNull()
)

valid_items = items_checked.filter(
    F.col("_reject_reason").isNull()
)


# ---------------------------------------------------------
# 10. CALCULATE SALES METRICS
# ---------------------------------------------------------

sales = valid_items.withColumn(
    "gross_revenue",
    (
        F.col("quantity_int").cast("decimal(18,2)") *
        F.col("unit_price_decimal")
    ).cast("decimal(18,2)")
).withColumn(
    "net_revenue",
    F.when(
        F.lower(F.col("_order_status")) == "cancelled",
        F.lit(0).cast("decimal(18,2)")
    ).otherwise(
        (
            F.col("quantity_int").cast("decimal(18,2)") *
            F.col("unit_price_decimal") *
            (
                F.lit(1) -
                F.col("discount_decimal") / F.lit(100)
            )
        ).cast("decimal(18,2)")
    )
).withColumn(
    "order_year",
    F.date_format(F.col("_order_date"), "yyyy")
).withColumn(
    "order_month",
    F.date_format(F.col("_order_date"), "MM")
)

silver_sales = sales.select(
    "order_item_id",
    "order_id",
    F.col("_customer_id").alias("customer_id"),
    "product_id",
    F.col("_product_name").alias("product_name"),
    F.col("_category").alias("category"),
    F.col("_region").alias("region"),
    F.col("_order_date").alias("order_date"),
    F.col("_order_status").alias("order_status"),
    F.col("quantity_int").alias("quantity"),
    F.col("unit_price_decimal").alias("unit_price"),
    F.col("discount_decimal").alias("discount_percent"),
    "gross_revenue",
    "net_revenue",
    "order_year",
    "order_month"
)


# ---------------------------------------------------------
# 11. WRITE SILVER DATA
# ---------------------------------------------------------

silver_sales.write \
    .mode("append") \
    .partitionBy("order_year", "order_month") \
    .parquet(SILVER_PATH)


# ---------------------------------------------------------
# 12. CREATE GOLD DAILY AGGREGATIONS
# ---------------------------------------------------------

gold_daily_sales = silver_sales.groupBy(
    "order_date",
    "region",
    "category",
    "order_year",
    "order_month"
).agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.sum("quantity").alias("units_sold"),
    F.sum("gross_revenue").alias("gross_revenue"),
    F.sum("net_revenue").alias("net_revenue")
)


# ---------------------------------------------------------
# 13. WRITE GOLD DATA
# ---------------------------------------------------------

gold_daily_sales.write \
    .mode("append") \
    .partitionBy("order_year", "order_month") \
    .parquet(GOLD_PATH)


# ---------------------------------------------------------
# 14. PREPARE QUARANTINE RECORDS
# ---------------------------------------------------------

def make_quarantine(df, source_name, id_column):
    return df.select(
        F.lit(source_name).alias("source_dataset"),
        F.col(id_column).cast("string").alias("record_id"),
        F.col("_reject_reason").alias("rejection_reason"),
        F.to_json(
            F.struct(*[F.col(c) for c in df.columns])
        ).alias("raw_record")
    )


orders_quarantine = make_quarantine(
    orders_bad,
    "orders",
    "order_id"
)

items_quarantine = make_quarantine(
    invalid_items,
    "order_items",
    "order_item_id"
)

duplicates_quarantine = make_quarantine(
    duplicate_items,
    "order_items",
    "order_item_id"
)

quarantine_records = (
    orders_quarantine
    .unionByName(items_quarantine)
    .unionByName(duplicates_quarantine)
)


# ---------------------------------------------------------
# 15. WRITE QUARANTINE DATA
# ---------------------------------------------------------

quarantine_records.write \
    .mode("append") \
    .parquet(QUARANTINE_PATH)


# ---------------------------------------------------------
# 16. COMMIT JOB BOOKMARKS
# ---------------------------------------------------------

job.commit()
