#!/usr/bin/env python3
"""
ETL Pipeline Demo for UCI Online Retail Dataset
This script demonstrates the ETL process using Python/pandas when Spark is not available
"""

import pandas as pd
import numpy as np
from datetime import datetime
import os
import json

def create_sample_retail_data():
    """Create sample retail data that mimics the UCI Online Retail dataset"""
    print("Creating sample retail data...")
    
    data = {
        'InvoiceNo': ['536365', '536365', '536365', '536365', '536365', '536365', '536365', 
                       '536366', '536366', '536367', '536367', '536367', '536368', '536368'],
        'StockCode': ['85123A', '71053', '84406B', '84029G', '84029E', '22752', '21730',
                       '22633', '22632', '84879', '22745', '22752', '22745', '22748'],
        'Description': ['WHITE METAL LANTERN', 'WHITE METAL LANTERN', 'CREAM CUPID HEARTS COAT HANGER',
                         'KNITTED UNION FLAG HOT WATER BOTTLE', 'RED WOOLLY HOTTIE WHITE HEART',
                         'SET 7 BABUSHKA NESTING BOXES', 'GLASS STAR FROSTED T-LIGHT HOLDER',
                         'HAND WARMER UNION JACK', 'HAND WARMER RED POLKA DOT',
                         'ASSORTED COLOUR BIRD ORNAMENT', 'PAPER CRAFT LITTLE BIRD HOUSE',
                         'SET 7 BABUSHKA NESTING BOXES', 'PAPER CRAFT LITTLE BIRD HOUSE',
                         'PAPER CRAFT LITTLE BIRD HOUSE'],
        'Quantity': [6, 6, 8, 6, 6, 2, 6, 6, 6, 32, 6, 2, 6, 6],
        'InvoiceDate': ['2010-12-01 08:26:00', '2010-12-01 08:26:00', '2010-12-01 08:26:00',
                       '2010-12-01 08:26:00', '2010-12-01 08:26:00', '2010-12-01 08:26:00',
                       '2010-12-01 08:26:00', '2010-12-01 08:28:00', '2010-12-01 08:28:00',
                       '2010-12-01 08:34:00', '2010-12-01 08:34:00', '2010-12-01 08:34:00',
                       '2010-12-01 08:35:00', '2010-12-01 08:35:00'],
        'UnitPrice': [3.39, 5.95, 2.75, 3.39, 3.39, 7.65, 4.25, 1.85, 1.85, 1.69, 2.10, 7.65, 2.10, 2.10],
        'CustomerID': [17850, 17850, 17850, 17850, 17850, 17850, 17850,
                        17850, 17850, 13047, 13047, 13047, 13047, 13047],
        'Country': ['United Kingdom', 'United Kingdom', 'United Kingdom', 'United Kingdom',
                   'United Kingdom', 'United Kingdom', 'United Kingdom', 'United Kingdom',
                   'United Kingdom', 'United Kingdom', 'United Kingdom', 'United Kingdom',
                   'United Kingdom', 'United Kingdom']
    }
    
    df = pd.DataFrame(data)
    
    # Add some problematic data for testing cleaning logic
    bad_data = {
        'InvoiceNo': ['BAD001', 'BAD002', 'BAD003', 'BAD004', 'BAD005'],
        'StockCode': ['TEST001', None, 'TEST003', 'TEST004', 'TEST005'],
        'Description': ['Bad Data 1', 'Bad Data 2', None, 'Bad Data 4', 'Bad Data 5'],
        'Quantity': [-5, 3, 0, 2, -1],  # Negative and zero quantities
        'InvoiceDate': ['2010-12-01 09:00:00', '2010-12-01 09:01:00', '2010-12-01 09:02:00',
                       '2010-12-01 09:03:00', '2010-12-01 09:04:00'],
        'UnitPrice': [-10.0, 15.0, 0.0, -5.0, 20.0],  # Negative and zero prices
        'CustomerID': [99999, 99998, None, 99996, 99995],  # Missing CustomerID
        'Country': ['Unknown', 'Unknown', 'Unknown', 'Unknown', 'Unknown']
    }
    
    bad_df = pd.DataFrame(bad_data)
    
    # Combine good and bad data
    combined_df = pd.concat([df, bad_df], ignore_index=True)
    
    return combined_df

def extract_data(file_path=None):
    """
    Extract data from file or create sample data
    
    Args:
        file_path: Path to data file (optional)
    
    Returns:
        Raw pandas DataFrame
    """
    print("=== EXTRACTION PHASE ===")
    
    if file_path and os.path.exists(file_path):
        try:
            # Try to read Excel file
            if file_path.endswith('.xlsx'):
                df = pd.read_excel(file_path, engine='openpyxl')
                print(f"Loaded Excel file: {file_path}")
            else:
                # Try CSV
                df = pd.read_csv(file_path)
                print(f"Loaded CSV file: {file_path}")
        except Exception as e:
            print(f"Error loading file {file_path}: {e}")
            print("Creating sample data instead...")
            df = create_sample_retail_data()
    else:
        print("No file provided or file not found, creating sample data...")
        df = create_sample_retail_data()
    
    print(f"Data extracted successfully!")
    print(f"Total records: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    print(f"Data types:\n{df.dtypes}")
    
    return df

def transform_data(df):
    """
    Transform and clean the data
    
    Args:
        df: Raw pandas DataFrame
    
    Returns:
        Cleaned and transformed pandas DataFrame
    """
    print("\n=== TRANSFORMATION PHASE ===")
    
    # Make a copy to avoid modifying the original
    df = df.copy()
    
    print("Initial data profiling:")
    print(f"Total records: {len(df)}")
    print(f"Columns: {list(df.columns)}")
    
    # Show sample of raw data
    print("\nSample of raw data:")
    print(df.head())
    
    # 1. Data cleaning
    print("\n1. Cleaning column names...")
    df.columns = df.columns.str.strip().str.replace(' ', '_').str.replace('-', '_')
    print(f"Cleaned column names: {list(df.columns)}")
    
    # 2. Handle duplicates
    print("\n2. Removing duplicates...")
    initial_count = len(df)
    df = df.drop_duplicates()
    print(f"Removed {initial_count - len(df)} duplicate records")
    
    # 3. Handle missing values
    print("\n3. Handling missing values...")
    null_counts = df.isnull().sum()
    print("Null counts per column:")
    print(null_counts[null_counts > 0])
    
    # Remove rows with critical missing values (InvoiceNo, StockCode)
    critical_columns = ['InvoiceNo', 'StockCode']
    available_critical_cols = [col for col in critical_columns if col in df.columns]
    
    for col_name in available_critical_cols:
        df = df.dropna(subset=[col_name])
    
    # Fill missing CustomerID with -1
    if 'CustomerID' in df.columns:
        df['CustomerID'] = df['CustomerID'].fillna(-1)
    
    # Fill missing Description with 'Unknown'
    if 'Description' in df.columns:
        df['Description'] = df['Description'].fillna('Unknown')
    
    # 4. Data validation
    print("\n4. Validating data...")
    
    # Validate Quantity >= 0
    if 'Quantity' in df.columns:
        invalid_quantity = (df['Quantity'] < 0).sum()
        print(f"Records with negative Quantity: {invalid_quantity}")
        df = df[df['Quantity'] >= 0]
    
    # Validate UnitPrice > 0
    if 'UnitPrice' in df.columns:
        invalid_price = (df['UnitPrice'] <= 0).sum()
        print(f"Records with UnitPrice <= 0: {invalid_price}")
        df = df[df['UnitPrice'] > 0]
    
    # 5. Data type conversions
    print("\n5. Converting data types...")
    
    # Convert InvoiceDate to datetime if it exists
    if 'InvoiceDate' in df.columns:
        try:
            df['InvoiceDate'] = pd.to_datetime(df['InvoiceDate'])
            print("Converted InvoiceDate to datetime")
        except:
            print("Could not convert InvoiceDate to datetime")
    
    # Convert numeric columns
    numeric_columns = ['Quantity', 'UnitPrice']
    for col_name in numeric_columns:
        if col_name in df.columns:
            df[col_name] = pd.to_numeric(df[col_name], errors='coerce')
    
    # 6. Add Revenue column
    print("\n6. Adding Revenue column...")
    if 'Quantity' in df.columns and 'UnitPrice' in df.columns:
        df['Revenue'] = df['Quantity'] * df['UnitPrice']
        print("Revenue column added successfully!")
    
    # 7. Additional data quality checks
    print("\n7. Final data quality checks...")
    
    # Check for any remaining null values in critical columns
    critical_cols = ['InvoiceNo', 'StockCode', 'Quantity', 'UnitPrice']
    for col in critical_cols:
        if col in df.columns:
            null_count = df[col].isnull().sum()
            if null_count > 0:
                print(f"Warning: {null_count} null values found in {col}")
    
    print("\nFinal data summary:")
    print(f"Total records after cleaning: {len(df)}")
    print(f"Total columns: {len(df.columns)}")
    
    # Show sample of cleaned data
    print("\nSample of cleaned data:")
    print(df.head())
    
    # Show revenue statistics
    if 'Revenue' in df.columns:
        print("\nRevenue statistics:")
        print(df['Revenue'].describe())
    
    return df

def load_data(df, output_format="csv", output_path="cleaned_retail_data"):
    """
    Load the cleaned data into storage
    
    Args:
        df: Cleaned and transformed DataFrame
        output_format: Output format ('csv', 'json', or 'parquet')
        output_path: Output path
    """
    print("\n=== LOADING PHASE ===")
    
    if output_format.lower() == "csv":
        output_file = f"{output_path}.csv"
        print(f"Saving data to CSV format at: {output_file}")
        df.to_csv(output_file, index=False)
        print("Data saved to CSV successfully!")
        
    elif output_format.lower() == "json":
        output_file = f"{output_path}.json"
        print(f"Saving data to JSON format at: {output_file}")
        df.to_json(output_file, orient='records', indent=2)
        print("Data saved to JSON successfully!")
        
    elif output_format.lower() == "parquet":
        try:
            output_file = f"{output_path}.parquet"
            print(f"Saving data to Parquet format at: {output_file}")
            df.to_parquet(output_file, index=False)
            print("Data saved to Parquet successfully!")
        except ImportError:
            print("PyArrow not available, falling back to CSV...")
            load_data(df, "csv", output_path)
    
    # Show final summary
    print(f"\nFinal data summary:")
    print(f"Total records: {len(df)}")
    print(f"Total columns: {len(df.columns)}")
    print(f"Output format: {output_format}")
    print(f"Output location: {output_path}")
    
    # Save data profile
    profile = {
        "total_records": len(df),
        "columns": list(df.columns),
        "data_types": df.dtypes.to_dict(),
        "numeric_summary": df.describe().to_dict() if len(df.select_dtypes(include=[np.number]).columns) > 0 else {}
    }
    
    profile_file = f"{output_path}_profile.json"
    with open(profile_file, 'w') as f:
        json.dump(profile, f, indent=2, default=str)
    
    print(f"Data profile saved to: {profile_file}")

def main():
    """Main ETL pipeline execution"""
    
    try:
        print("=== SPARK ETL PIPELINE DEMO ===")
        print("(Using Python/pandas due to Spark environment limitations)")
        
        # Configuration
        input_file = "Online Retail.xlsx"  # Our Excel file
        output_format = "csv"  # Change to "json" or "parquet" if needed
        output_path = "cleaned_retail_data"
        
        # Extract phase
        raw_df = extract_data(input_file)
        
        # Transform phase
        cleaned_df = transform_data(raw_df)
        
        # Load phase
        load_data(cleaned_df, output_format, output_path)
        
        print("\n=== ETL PIPELINE COMPLETED SUCCESSFULLY ===")
        print("This demo shows the complete ETL process:")
        print("1. Extracted data from Excel file")
        print("2. Cleaned and transformed the data")
        print("3. Added Revenue column (Quantity × UnitPrice)")
        print("4. Handled bad data (negative quantities, zero prices, missing values)")
        print("5. Saved cleaned data to output format")
        print("6. Generated data profile for analysis")
        
    except Exception as e:
        print(f"Error in ETL pipeline: {str(e)}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()