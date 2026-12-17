from contextlib import closing

import happybase
from pyspark.sql import SparkSession

SOURCE = "hdfs://localhost:9000/data/Retail_Transactions_Dataset.csv"


def write_partition(rows):
    with closing(happybase.Connection("127.0.0.1", 9090)) as connection:
        table = connection.table("Retail")
        count = 0
        with table.batch(batch_size=500) as batch:
            for row in rows:
                values = {column: value.encode() for column, value in zip(columns, row[1:])}
                batch.put(row.Transaction_ID.encode(), values)
                count += 1
        yield count


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Retail - HDFS to HBase").getOrCreate()
    try:
        data = spark.read.csv(SOURCE, header=True)
        columns = [f"tx:{name}".encode() for name in data.columns[1:]]
        print("Источник:", SOURCE)
        print("HBase: Retail | ключ: Transaction_ID | столбцов в tx:", len(columns))
        total = data.rdd.mapPartitions(write_partition).sum()
        print("Записано транзакций:", total)
    finally:
        spark.stop()
