from pyspark.sql import functions as sf
from pyspark.sql.window import Window

rwindow = Window.orderBy(sf.desc("total_units"))

categ_transactions = products.join(transactions,
  on="product_id",
  how="inner"
).select(
  products.category,
  transactions.quantity,
  transactions.total_amount
)

group_result = (
  categ_transactions
  .groupby("category")
  .agg(
    sf.sum("total_amount").alias("total_revenue"),
    sf.sum("quantity").alias("total_units")
  )
)

result = group_result.withColumn(
  "position",
  sf.rank().over(rwindow)
)
  
#transactions.show(20)
