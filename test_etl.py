#!/usr/bin/env python3
"""
Test script for the Spark ETL Pipeline
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, count, sum as spark_sum, lit
import os

def create_sample_data():
    """Create sample data if Excel file cannot be processed"""
    print("Creating sample data for testing...")
    
    sample_data = [
        ("536365", "85123A", "WHITE METAL LANTERN", 6, 3.39, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "71053", "WHITE METAL LANTERN", 6, 5.95, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "84406B", "CREAM CUPID HEARTS COAT HANGER", 8, 2.75, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "84029G", "KNITTED UNION FLAG HOT WATER BOTTLE", 6, 3.39, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "84029E", "RED WOOLLY HOTTIE WHITE HEART", 6, 3.39, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "22752", "SET 7 BABUSHKA NESTING BOXES", 2, 7.65, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536365", "21730", "GLASS STAR FROSTED T-LIGHT HOLDER", 6, 4.25, "2010-12-01 08:26:00", "17850", "United Kingdom"),
        ("536366", "22633", "HAND WARMER UNION JACK", 6, 1.85, "2010-12-01 08:28:00", "17850", "United Kingdom"),
        ("536366", "22632", "HAND WARMER RED POLKA DOT", 6, 1.85, "2010-12-01 08:28:00", "17850", "United Kingdom"),
        ("536367", "84879", "ASSORTED COLOUR BIRD ORNAMENT", 32, 1.69, "2010-12-01 08:34:00", "13047", "United Kingdom")
    ]
    
    columns = ["InvoiceNo", "StockCode", "Description", "Quantity", "UnitPrice", "InvoiceDate", "CustomerID", "Country"]
    
    return sample_data, columns

def main():
    """Test the ETL pipeline with sample data"""
    
    # Create Spark session
    spark = SparkSession.builder \
        .appName("OnlineRetailETLTest") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.master", "local[*]") \
        .config("spark.driver.host", "localhost") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        print("=== TESTING SPARK ETL PIPELINE ===")
        
        # Try to read the Excel file first
        excel_file = "Online Retail.xlsx"
        
        if os.path.exists(excel_file):
            print(f"Found Excel file: {excel_file}")
            
            try:
                # Try to read with pandas
                import pandas as pd
                pandas_df = pd.read_excel(excel_file, engine='openpyxl')
                df = spark.createDataFrame(pandas_df)
                print(f"Successfully loaded Excel file with {df.count()} records")
                
            except Exception as e:
                print(f"Could not read Excel file: {e}")
                print("Creating sample data instead...")
                sample_data, columns = create_sample_data()
                df = spark.createDataFrame(sample_data, columns)
                
        else:
            print("Excel file not found, creating sample data...")
            sample_data, columns = create_sample_data()
            df = spark.createDataFrame(sample_data, columns)
        
        print("\nOriginal data:")
        print(f"Records: {df.count()}")
        print(f"Columns: {len(df.columns)}")
        df.show(5)
        
        # Data cleaning
        print("\n=== DATA CLEANING ===")
        
        # Remove duplicates
        initial_count = df.count()
        df = df.dropDuplicates()
        print(f"Removed {initial_count - df.count()} duplicate records")
        
        # Validate data
        print("Validating data...")
        
        # Check for negative quantities
        if 'Quantity' in df.columns:
            invalid_qty = df.filter(col('Quantity') < 0).count()
            print(f"Records with negative Quantity: {invalid_qty}")
            df = df.filter(col('Quantity') >= 0)
        
        # Check for non-positive unit prices
        if 'UnitPrice' in df.columns:
            invalid_price = df.filter(col('UnitPrice') <= 0).count()
            print(f"Records with UnitPrice <= 0: {invalid_price}")
            df = df.filter(col('UnitPrice') > 0)
        
        # Add Revenue column
        if 'Quantity' in df.columns and 'UnitPrice' in df.columns:
            df = df.withColumn('Revenue', col('Quantity') * col('UnitPrice'))
            print("Added Revenue column")
        
        print(f"\nCleaned data:")
        print(f"Records: {df.count()}")
        print(f"Columns: {len(df.columns)}")
        df.show(5)
        
        # Save to Parquet
        print("\n=== SAVING DATA ===")
        output_path = "cleaned_retail_data"
        df.write.mode("overwrite").parquet(output_path)
        print(f"Data saved to Parquet format at: {output_path}")
        
        # Verify saved data
        saved_df = spark.read.parquet(output_path)
        print(f"Verified saved data: {saved_df.count()} records")
        
        print("\n=== ETL PIPELINE TEST COMPLETED SUCCESSFULLY ===")
        
    except Exception as e:
        print(f"Error in ETL pipeline test: {str(e)}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()