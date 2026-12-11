from pyspark.sql import functions as F

result = customers.select(
    F.concat(
        F.col("first_name"),
        F.lit(" "),
        F.col("last_name")
    ).alias("full_name"),
    F.col("customer_id"),
    F.col("country")
).orderBy(
    F.col("full_name").asc(),
    F.col("customer_id").asc()
)

result.show()
