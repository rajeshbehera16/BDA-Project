#!/usr/bin/env python3
"""
Utility script to convert Excel file to CSV format for easier processing
"""

import pandas as pd
import os

def convert_excel_to_csv(input_file, output_file=None):
    """
    Convert Excel file to CSV format
    
    Args:
        input_file: Path to input Excel file
        output_file: Path to output CSV file (optional)
    """
    if not os.path.exists(input_file):
        print(f"Error: Input file '{input_file}' not found!")
        return False
    
    if output_file is None:
        base_name = os.path.splitext(input_file)[0]
        output_file = f"{base_name}.csv"
    
    try:
        print(f"Reading Excel file: {input_file}")
        df = pd.read_excel(input_file, engine='openpyxl')
        
        print(f"Data shape: {df.shape}")
        print(f"Columns: {list(df.columns)}")
        
        print(f"Saving to CSV: {output_file}")
        df.to_csv(output_file, index=False)
        
        print("Conversion completed successfully!")
        
        # Show sample data
        print("\nSample data:")
        print(df.head())
        
        return True
        
    except Exception as e:
        print(f"Error during conversion: {str(e)}")
        return False

def main():
    # Try to find the Excel file
    possible_files = [
        "Online Retail.xlsx",
        "data.csv",  # This is actually our downloaded file
        "Online_Retail.xlsx",
        "online_retail.xlsx"
    ]
    
    input_file = None
    for file in possible_files:
        if os.path.exists(file):
            input_file = file
            break
    
    if input_file is None:
        print("Error: No Excel file found. Please ensure the dataset is downloaded.")
        return
    
    # Convert to CSV
    output_file = "online_retail.csv"
    success = convert_excel_to_csv(input_file, output_file)
    
    if success:
        print(f"\nDataset ready for Spark processing: {output_file}")
    else:
        print("\nFailed to convert dataset.")

if __name__ == "__main__":
    main()