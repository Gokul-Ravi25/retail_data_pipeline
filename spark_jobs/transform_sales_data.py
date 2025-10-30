from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType

schema_df = StructType([
    StructField('order_id', IntegerType(), False),
    StructField('order_date', StringType(), True),
    StructField('customer_id', IntegerType(), True),
    StructField('product_id', IntegerType(), True),
    StructField('quantity', IntegerType(), True),
    StructField('price', FloatType(), True),
])

spark = SparkSession.builder.appName("RetailSalesEtl").getOrCreate()

df = spark.read.csv("./data/sales_data.csv", header = True ,schema = schema_df)

df = df.withColumn("total", round(col("quantity") * col("price"), 2))

df.show(5)

# save transformed data back for Airflow to load

df.toPandas().to_csv("./data/sales_data_transofrmed.csv", index=False)

spark.stop()