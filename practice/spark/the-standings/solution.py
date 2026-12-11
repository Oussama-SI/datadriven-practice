from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Join transactions with products to get category
df = transactions.join(
    products,
    on="product_id",
    how="inner"
)

category_totals = df.groupBy("category").agg(
    F.sum("total_amount").alias("total_revenue"),
    F.sum("quantity").alias("total_units")
)

window_spec = Window.orderBy(F.desc("total_units"))

result = category_totals.withColumn(
    "position",
    F.rank().over(window_spec)
)

result.orderBy("position").show()
