from contextlib import closing

import happybase
from pyspark.sql import SparkSession, functions as F

OUTPUT = "hdfs://localhost:9000/practice-5/under-10"
FIELDS = [
    "Date", "Customer_Name", "Product", "Total_Items", "Total_Cost", "Payment_Method",
    "City", "Store_Type", "Discount_Applied", "Customer_Category", "Season", "Promotion",
]
COLUMNS = [f"tx:{field}".encode() for field in FIELDS]


def read_region(bounds):
    start, stop = bounds
    with closing(happybase.Connection("127.0.0.1", 9090)) as connection:
        table = connection.table("Retail")
        rows = table.scan(row_start=start, row_stop=stop, batch_size=500)
        for key, cells in rows:
            yield (key.decode(), *(cells[column].decode() for column in COLUMNS))


def read_retail(spark):
    with closing(happybase.Connection("127.0.0.1", 9090)) as connection:
        regions = connection.table("Retail").regions()
    ranges = [(r["start_key"] or None, r["end_key"] or None) for r in regions]
    rows = spark.sparkContext.parallelize(ranges, len(ranges)).flatMap(read_region)
    schema = ", ".join(f"{field} STRING" for field in ["Transaction_ID", *FIELDS])
    df = spark.createDataFrame(rows, schema)
    return df.withColumn("Total_Cost", F.col("Total_Cost").cast("decimal(12,2)"))


def top_five(data, column, metric):
    return (data.groupBy(column).agg(F.count("*").alias(metric))
            .orderBy(F.desc(metric), F.asc(column)).limit(5))


def queries(data):
    print("HBase | Retail | транзакций:", data.count())
    cheap = data.where(F.col("Total_Cost") < 10).orderBy("Transaction_ID")
    print("1. Транзакций дешевле 10 у.е.:", cheap.count())
    cheap.select("Transaction_ID", "Customer_Name", "Total_Cost", "Payment_Method").show(5, False)
    cheap.coalesce(1).write.mode("overwrite").csv(OUTPUT, header=True)
    print("Полная выборка:", OUTPUT)

    credit = data.where(F.col("Payment_Method") == "Credit Card")
    print("2. Сумма покупок по кредитным картам:", credit.agg(F.sum("Total_Cost")).first()[0])

    print("3. ТОП-5 покупателей по числу транзакций")
    top_five(data, "Customer_Name", "Transactions").show(truncate=False)

    products = F.from_json("Product", "array<string>", {"allowSingleQuotes": "true"})
    items = data.select(F.explode(products).alias("Item"))
    print("4. ТОП-5 товаров по числу вхождений в чеках")
    top_five(items, "Item", "Purchases").show(truncate=False)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Retail - HBase queries").getOrCreate()
    try:
        queries(read_retail(spark).cache())
    finally:
        spark.stop()
