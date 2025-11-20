#!/usr/bin/env python3
from pyspark.sql import SparkSession

def main():
    spark = (
        SparkSession.builder
        .appName("SparkSmokeTest")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    try:
        df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "val"])
        print("Count:", df.count())
        df.show()
        out = "smoke_parquet"
        df.write.mode("overwrite").parquet(out)
        print("Wrote Parquet to:", out)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()