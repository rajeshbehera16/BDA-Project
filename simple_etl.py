#!/usr/bin/env python3
"""
Simple ETL Pipeline for UCI Online Retail Dataset
This script demonstrates the ETL process using basic Python libraries
"""

import csv
import json
import os
from datetime import datetime

def read_csv_file(file_path):
    """Read CSV file and return data as list of dictionaries"""
    print(f"Reading CSV file: {file_path}")
    
    data = []
    try:
        with open(file_path, 'r', encoding='utf-8') as file:
            csv_reader = csv.DictReader(file)
            for row in csv_reader:
                data.append(row)
        
        print(f"Successfully loaded {len(data)} records")
        return data
        
    except FileNotFoundError:
        print(f"File {file_path} not found")
        return []
    except Exception as e:
        print(f"Error reading file: {e}")
        return []

def clean_and_validate_data(data):
    """
    Clean and validate the data
    
    Args:
        data: List of dictionaries containing raw data
    
    Returns:
        Cleaned list of dictionaries
    """
    print("\n=== TRANSFORMATION PHASE ===")
    
    print(f"Initial record count: {len(data)}")
    
    # 1. Remove duplicates
    print("\n1. Removing duplicates...")
    seen = set()
    unique_data = []
    
    for record in data:
        # Create a unique key based on InvoiceNo and StockCode
        key = f"{record.get('InvoiceNo', '')}_{record.get('StockCode', '')}"
        if key not in seen:
            seen.add(key)
            unique_data.append(record)
    
    removed_duplicates = len(data) - len(unique_data)
    print(f"Removed {removed_duplicates} duplicate records")
    data = unique_data
    
    # 2. Validate and clean individual records
    print("\n2. Validating and cleaning records...")
    
    cleaned_data = []
    invalid_records = []
    
    for i, record in enumerate(data):
        try:
            # Clean record
            clean_record = {}
            
            # InvoiceNo - required, cannot be None
            invoice_no = record.get('InvoiceNo', '').strip()
            if not invoice_no:
                raise ValueError("Missing InvoiceNo")
            clean_record['InvoiceNo'] = invoice_no
            
            # StockCode - required, cannot be None
            stock_code = record.get('StockCode', '').strip()
            if not stock_code:
                raise ValueError("Missing StockCode")
            clean_record['StockCode'] = stock_code
            
            # Description - optional, fill with 'Unknown' if missing
            description = record.get('Description', '').strip()
            clean_record['Description'] = description if description else 'Unknown'
            
            # Quantity - must be >= 0
            quantity_str = record.get('Quantity', '0').strip()
            try:
                quantity = float(quantity_str)
                if quantity < 0:
                    raise ValueError("Negative quantity")
                clean_record['Quantity'] = int(quantity)
            except (ValueError, TypeError):
                raise ValueError(f"Invalid Quantity: {quantity_str}")
            
            # UnitPrice - must be > 0
            unit_price_str = record.get('UnitPrice', '0').strip()
            try:
                unit_price = float(unit_price_str)
                if unit_price <= 0:
                    raise ValueError("Non-positive unit price")
                clean_record['UnitPrice'] = round(unit_price, 2)
            except (ValueError, TypeError):
                raise ValueError(f"Invalid UnitPrice: {unit_price_str}")
            
            # InvoiceDate - optional, try to parse
            invoice_date = record.get('InvoiceDate', '').strip()
            if invoice_date:
                try:
                    # Try to parse various date formats
                    clean_record['InvoiceDate'] = invoice_date
                except:
                    clean_record['InvoiceDate'] = 'Unknown'
            else:
                clean_record['InvoiceDate'] = 'Unknown'
            
            # CustomerID - optional, fill with -1 if missing
            customer_id = record.get('CustomerID', '').strip()
            try:
                clean_record['CustomerID'] = int(float(customer_id)) if customer_id else -1
            except (ValueError, TypeError):
                clean_record['CustomerID'] = -1
            
            # Country - optional, fill with 'Unknown' if missing
            country = record.get('Country', '').strip()
            clean_record['Country'] = country if country else 'Unknown'
            
            # Add Revenue column
            clean_record['Revenue'] = round(clean_record['Quantity'] * clean_record['UnitPrice'], 2)
            
            cleaned_data.append(clean_record)
            
        except Exception as e:
            invalid_records.append({
                'record_index': i,
                'error': str(e),
                'original_record': record
            })
    
    print(f"Cleaned {len(cleaned_data)} records")
    print(f"Found {len(invalid_records)} invalid records")
    
    if invalid_records:
        print("\nSample of invalid records:")
        for i, invalid in enumerate(invalid_records[:3]):
            print(f"  Record {invalid['record_index']}: {invalid['error']}")
    
    return cleaned_data, invalid_records

def save_data(data, output_format="csv", output_path="cleaned_retail_data"):
    """
    Save cleaned data to file
    
    Args:
        data: Cleaned data list
        output_format: Output format ('csv' or 'json')
        output_path: Output path
    """
    print("\n=== LOADING PHASE ===")
    
    if not data:
        print("No data to save!")
        return
    
    if output_format.lower() == "csv":
        output_file = f"{output_path}.csv"
        print(f"Saving data to CSV: {output_file}")
        
        with open(output_file, 'w', newline='', encoding='utf-8') as file:
            if data:
                fieldnames = data[0].keys()
                writer = csv.DictWriter(file, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        
        print("CSV file saved successfully!")
        
    elif output_format.lower() == "json":
        output_file = f"{output_path}.json"
        print(f"Saving data to JSON: {output_file}")
        
        with open(output_file, 'w', encoding='utf-8') as file:
            json.dump(data, file, indent=2)
        
        print("JSON file saved successfully!")
    
    # Generate summary report
    summary = {
        "total_records": len(data),
        "columns": list(data[0].keys()) if data else [],
        "processing_timestamp": datetime.now().isoformat(),
        "output_format": output_format,
        "output_file": output_file
    }
    
    if data:
        # Calculate basic statistics for numeric columns
        numeric_stats = {}
        for col in ['Quantity', 'UnitPrice', 'Revenue']:
            if col in data[0]:
                values = [record[col] for record in data]
                numeric_stats[col] = {
                    "min": min(values),
                    "max": max(values),
                    "avg": round(sum(values) / len(values), 2),
                    "sum": sum(values)
                }
        
        summary["numeric_statistics"] = numeric_stats
    
    summary_file = f"{output_path}_summary.json"
    with open(summary_file, 'w', encoding='utf-8') as file:
        json.dump(summary, file, indent=2)
    
    print(f"Summary report saved to: {summary_file}")
    
    # Show final summary
    print(f"\nFinal data summary:")
    print(f"Total records: {len(data)}")
    print(f"Total columns: {len(data[0]) if data else 0}")
    print(f"Output format: {output_format}")
    print(f"Output location: {output_file}")

def main():
    """Main ETL pipeline execution"""
    
    try:
        print("=== ETL PIPELINE DEMONSTRATION ===")
        print("Processing UCI Online Retail Dataset")
        
        # Configuration
        input_file = "sample_data.csv"  # Our sample data file
        output_format = "csv"  # Change to "json" if needed
        output_path = "cleaned_retail_data"
        
        # Extract phase
        raw_data = read_csv_file(input_file)
        
        if not raw_data:
            print("No data to process!")
            return
        
        # Transform phase
        cleaned_data, invalid_records = clean_and_validate_data(raw_data)
        
        # Load phase
        save_data(cleaned_data, output_format, output_path)
        
        print("\n=== ETL PIPELINE COMPLETED SUCCESSFULLY ===")
        print("\nPipeline Summary:")
        print(f"- Extracted {len(raw_data)} raw records")
        print(f"- Cleaned {len(cleaned_data)} valid records")
        print(f"- Identified {len(invalid_records)} invalid records")
        print(f"- Generated Revenue column (Quantity × UnitPrice)")
        print(f"- Saved cleaned data to {output_path}.{output_format}")
        print(f"- Generated data summary report")
        
        print("\nKey Transformations Applied:")
        print("✓ Removed duplicate records")
        print("✓ Validated Quantity >= 0")
        print("✓ Validated UnitPrice > 0")
        print("✓ Handled missing values (CustomerID, Description, Country)")
        print("✓ Added Revenue calculation")
        print("✓ Generated data quality report")
        
    except Exception as e:
        print(f"Error in ETL pipeline: {str(e)}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()