#!/usr/bin/env python3
"""
Spark ETL Pipeline for UCI Online Retail Dataset
This script implements a complete ETL pipeline using PySpark to process
online retail transaction data.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, count, sum as spark_sum, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
import os

def create_spark_session():
    """Create and configure Spark session with Hive support"""
    spark = (
        SparkSession.builder
        .appName("OnlineRetailETL")
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow")
        # Reduce shuffle complexity and disable aggressive codegen to avoid JIT issues
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def extract_data(spark, file_path):
    """
    Extract data from CSV file into Spark DataFrame
    """
    print("=== EXTRACTION PHASE ===")
    print(f"Loading CSV file from: {file_path}")

    # Define explicit schema matching the UCI Online Retail dataset
    schema = StructType([
        StructField("InvoiceNo", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("UnitPrice", DoubleType(), True),
        StructField("CustomerID", IntegerType(), True),
        StructField("Country", StringType(), True),
    ])

    spark_df = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv(file_path)

    print(f"Data extracted successfully!")
    print(f"Total records: {spark_df.count()}")
    print(f"Columns: {len(spark_df.columns)}")
    
    print("Schema:")
    spark_df.printSchema()
    print("\nSample data:")
    spark_df.show(5, truncate=False)

    return spark_df

def transform_data(df):
    """
    Transform and clean the data
    
    Args:
        df: Raw Spark DataFrame
    
    Returns:
        Cleaned and transformed Spark DataFrame
    """
    print("\n=== TRANSFORMATION PHASE ===")
    
    # Initial data profiling
    print("Initial data profiling:")
    print(f"Total records: {df.count()}")
    print(f"Total columns: {len(df.columns)}")
    
    # Show column names for reference
    print(f"Column names: {df.columns}")
    
    # Clean column names (remove spaces and special characters)
    for col_name in df.columns:
        clean_name = col_name.strip().replace(" ", "_").replace("-", "_")
        df = df.withColumnRenamed(col_name, clean_name)
    
    print(f"Cleaned column names: {df.columns}")
    
    # Data cleaning steps
    print("\n1. Removing duplicates...")
    initial_count = df.count()
    df = df.dropDuplicates()
    after_dedup_count = df.count()
    print(f"Removed {initial_count - after_dedup_count} duplicate records")
    
    print("\n2. Handling null values...")
    # Show null counts for each column
    null_counts = df.select([count(when(col(c).isNull() | isnan(c), c)).alias(c) for c in df.columns])
    print("Null counts per column:")
    null_counts.show()
    
    # Remove rows with critical null values (InvoiceNo, StockCode, Quantity, UnitPrice)
    critical_columns = ['InvoiceNo', 'StockCode', 'Quantity', 'UnitPrice']
    available_critical_cols = [col for col in critical_columns if col in df.columns]
    
    if available_critical_cols:
        for col_name in available_critical_cols:
            df = df.filter(col(col_name).isNotNull())
    
    print("\n3. Data validation and cleaning...")
    
    # Validate Quantity >= 0
    if 'Quantity' in df.columns:
        invalid_quantity = df.filter(col('Quantity') < 0).count()
        print(f"Records with negative Quantity: {invalid_quantity}")
        df = df.filter(col('Quantity') >= 0)
    
    # Validate UnitPrice > 0
    if 'UnitPrice' in df.columns:
        invalid_price = df.filter(col('UnitPrice') <= 0).count()
        print(f"Records with UnitPrice <= 0: {invalid_price}")
        df = df.filter(col('UnitPrice') > 0)
    
    # Handle missing CustomerID (fill with -1 or keep as null)
    if 'CustomerID' in df.columns:
        df = df.fillna({'CustomerID': -1})
    
    print("\n4. Adding Revenue column...")
    if 'Quantity' in df.columns and 'UnitPrice' in df.columns:
        df = df.withColumn('Revenue', col('Quantity') * col('UnitPrice'))
        print("Revenue column added successfully!")
    
    # Data type conversions
    print("\n5. Converting data types...")
    
    # Convert InvoiceDate to timestamp if it exists
    if 'InvoiceDate' in df.columns:
        try:
            df = df.withColumn('InvoiceDate', col('InvoiceDate').cast('timestamp'))
        except:
            print("Could not convert InvoiceDate to timestamp")
    
    # Convert numeric columns
    numeric_columns = ['Quantity', 'UnitPrice']
    for col_name in numeric_columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast('double'))
    
    print("\nFinal data summary:")
    print(f"Total records after cleaning: {df.count()}")
    print(f"Total columns: {len(df.columns)}")
    
    return df

def introduce_bad_data(df, spark):
    """
    Manually introduce bad data for testing cleaning logic
    """
    print("\n=== INTRODUCING BAD DATA FOR TESTING ===")

    # Create some bad data samples matching schema: 
    # (InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country)
    bad_data = [
        (None, "TEST001", "Bad Data Item 1", -5, "2010-12-01 09:00:00", -10.0, 99999, "United Kingdom"),
        ("INV999", None, "Bad Data Item 2", 3, "2010-12-01 09:01:00", 15.0, 99998, "United Kingdom"),
        ("INV998", "TEST002", None, 0, "2010-12-01 09:02:00", 0.0, None, "United Kingdom"),
        ("INV997", "TEST003", "Bad Data Item 4", 2, "2010-12-01 09:03:00", -5.0, 99996, "United Kingdom"),
        ("INV996", "TEST004", "Bad Data Item 5", -1, "2010-12-01 09:04:00", 20.0, 99995, "United Kingdom"),
    ]

    columns = df.columns
    bad_df = spark.createDataFrame(bad_data, columns)
    df_with_bad_data = df.union(bad_df)

    print(f"Added {bad_df.count()} records with bad data for testing")
    print("Bad data samples:")
    bad_df.show()

    return df_with_bad_data

def load_data(df, output_format="parquet", output_path="cleaned_data"):
    """
    Load the cleaned data into storage (Parquet or Hive table)
    
    Args:
        df: Cleaned and transformed DataFrame
        output_format: Output format ('parquet' or 'hive')
        output_path: Output path or table name
    """
    print("\n=== LOADING PHASE ===")
    
    if output_format.lower() == "parquet":
        print(f"Saving data to Parquet format at: {output_path}")
        df.write \
            .mode("overwrite") \
            .parquet(output_path)
        print("Data saved to Parquet successfully!")
        
    elif output_format.lower() == "hive":
        print(f"Saving data to Hive table: {output_path}")
        df.write \
            .mode("overwrite") \
            .saveAsTable(output_path)
        print("Data saved to Hive table successfully!")
    
    # Show final summary
    print(f"\nFinal data summary:")
    print(f"Total records: {df.count()}")
    print(f"Total columns: {len(df.columns)}")
    print(f"Output format: {output_format}")
    print(f"Output location: {output_path}")

def main():
    """Main ETL pipeline execution"""
    
    spark = create_spark_session()
    
    try:
        # Configuration
        input_file = "sample_data.csv"  # Use sample CSV to avoid Excel/pandas
        output_format = "parquet"  # Change to "hive" if needed
        output_path = "spark_cleaned_retail_data"  # Parquet directory
        
        # Extract phase
        raw_df = extract_data(spark, input_file)
        
        # Introduce bad data for testing (optional - comment out for production)
        raw_df = introduce_bad_data(raw_df, spark)
        
        # Transform phase
        cleaned_df = transform_data(raw_df)
        
        # Load phase
        load_data(cleaned_df, output_format, output_path)
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()