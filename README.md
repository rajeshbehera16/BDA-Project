# BDA ETL Pipeline - UCI Online Retail Dataset

## Project Overview

This project implements a complete **Extract, Transform, Load (ETL)** pipeline for processing the **UCI Online Retail Dataset**. It provides multiple implementations using different technologies to accommodate various environments and requirements:

- **PySpark** - Distributed processing for large-scale data
- **Pandas** - In-memory data processing
- **Native Python** - Lightweight processing without external dependencies

## Dataset

**UCI Online Retail Dataset** - A transactional dataset containing online retail transaction data from an e-commerce platform.

**Key Fields:**
- `InvoiceNo`: Unique identifier for each transaction
- `StockCode`: Product code
- `Description`: Product description
- `Quantity`: Number of items purchased
- `InvoiceDate`: Date and time of transaction
- `UnitPrice`: Price per unit
- `CustomerID`: Unique customer identifier
- `Country`: Customer location

## Project Structure

```
BDA/
├── spark_etl_pipeline.py          # Main Spark-based ETL pipeline
├── etl_pipeline_demo.py           # Pandas-based ETL demo
├── simple_etl.py                  # Basic Python ETL implementation
├── convert_excel_to_csv.py        # Utility to convert Excel to CSV
├── test_etl.py                    # Test script for Spark pipeline
├── spark_smoke_test.py            # Smoke test for Spark setup
├── requirements.txt               # Python dependencies
├── Online Retail.xlsx             # Raw dataset (Excel format)
├── sample_data.csv                # Sample CSV for testing
├── cleaned_retail_data.csv        # Output - cleaned data (CSV)
├── cleaned_retail_data_summary.json # Data quality report (JSON)
└── README.md                      # This file
```

## Installation

### Prerequisites

- Python 3.7 or higher
- pip package manager

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Dependencies

```
pyspark==3.5.0        # Apache Spark for distributed processing
pandas==2.1.4         # Data manipulation library
numpy==1.24.3         # Numerical computing
openpyxl==3.1.2       # Excel file support
```

## Usage

### 1. Spark ETL Pipeline (Recommended for Large Datasets)

**File:** `spark_etl_pipeline.py`

Process data using Apache Spark with distributed computing:

```bash
python spark_etl_pipeline.py
```

**Features:**
- Distributed processing across multiple cores
- Handles large datasets efficiently
- Schema-based data validation
- Automatic data quality checks
- Parquet/Hive output formats

### 2. Pandas ETL Pipeline (Recommended for General Use)

**File:** `etl_pipeline_demo.py`

Process data using pandas (good balance between functionality and simplicity):

```bash
python etl_pipeline_demo.py
```

**Features:**
- In-memory data processing
- Support for multiple output formats (CSV, JSON, Parquet)
- Data profiling and statistics
- Handles missing values automatically

### 3. Simple Python ETL Pipeline (Lightweight)

**File:** `simple_etl.py`

Process data using pure Python (minimal dependencies):

```bash
python simple_etl.py
```

**Features:**
- No external dependencies beyond standard library
- CSV and JSON output support
- Detailed error reporting
- Summary statistics generation

### 4. Convert Excel to CSV

**File:** `convert_excel_to_csv.py`

Convert the original Excel file to CSV format for easier processing:

```bash
python convert_excel_to_csv.py
```

## ETL Pipeline Stages

### 1. **EXTRACTION PHASE**

Reads raw data from input files (Excel, CSV, or Parquet).

**Operations:**
- Define schema (for Spark)
- Load data into dataframes
- Display basic statistics
- Show sample records

### 2. **TRANSFORMATION PHASE**

Cleans and prepares data for analysis.

**Operations:**
- **Column cleaning:** Remove spaces and special characters from column names
- **Deduplication:** Remove duplicate records
- **Null handling:** 
  - Remove rows with critical missing values (InvoiceNo, StockCode, Quantity, UnitPrice)
  - Fill optional missing values (CustomerID → -1, Description → "Unknown")
- **Data validation:**
  - Quantity ≥ 0
  - UnitPrice > 0
- **Type conversion:** Convert columns to appropriate data types
- **Feature engineering:** Add `Revenue` column (Quantity × UnitPrice)
- **Data profiling:** Show statistics before and after cleaning

### 3. **LOADING PHASE**

Saves cleaned data to output storage.

**Output Formats:**
- **CSV:** Simple, human-readable format
- **JSON:** Hierarchical data structure
- **Parquet:** Efficient columnar storage (Spark)
- **Hive:** Distributed table format (Spark)

## Key Features

### Data Quality Checks

✓ Removes duplicate records
✓ Validates quantity (non-negative)
✓ Validates unit price (positive)
✓ Handles missing values intelligently
✓ Converts data types correctly
✓ Adds revenue calculations
✓ Generates data quality reports

### Output Artifacts

1. **Cleaned Data:** Main output file with processed records
2. **Data Profile:** JSON file with schema and statistics
3. **Summary Report:** JSON with aggregated metrics

### Bad Data Testing

The pipeline includes optional bad data injection for testing cleaning logic:

```python
bad_data = [
    (None, "TEST001", "Bad Data Item 1", -5, "...", -10.0, 99999, "..."),
    ("INV999", None, "Bad Data Item 2", 3, "...", 15.0, 99998, "..."),
    # ...
]
```

## Configuration

### Spark Settings (spark_etl_pipeline.py)

Modify the `create_spark_session()` function:

```python
spark = SparkSession.builder \
    .appName("OnlineRetailETL") \
    .master("local[*]")  # Change to "yarn" for cluster
    .config("spark.driver.host", "127.0.0.1") \
    .getOrCreate()
```

### Input/Output Configuration

Edit the `main()` function to customize:

```python
input_file = "sample_data.csv"      # Input file
output_format = "parquet"           # Output format: parquet, hive, csv
output_path = "cleaned_data"        # Output location
```

## Testing

### Run Spark Smoke Test

Verify Spark installation:

```bash
python spark_smoke_test.py
```

### Run Full ETL Test

```bash
python test_etl.py
```

## Output Examples

### Cleaned Data Summary (JSON)

```json
{
  "total_records": 500,
  "columns": ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country", "Revenue"],
  "data_types": {
    "InvoiceNo": "string",
    "Quantity": "integer",
    "Revenue": "double"
  },
  "numeric_summary": {
    "Quantity": {
      "min": 1,
      "max": 500,
      "avg": 45.2
    }
  }
}
```

### Sample Cleaned Data (CSV)

```
InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country,Revenue
536365,85123A,WHITE METAL LANTERN,6,2010-12-01,3.39,17850,United Kingdom,20.34
536366,22633,HAND WARMER UNION JACK,6,2010-12-01,1.85,17850,United Kingdom,11.10
```

## Performance Considerations

### Spark Pipeline

**Advantages:**
- Processes large datasets (100GB+) efficiently
- Distributed computing across cluster nodes
- Better for production environments

**Configuration Tips:**
```python
.config("spark.sql.shuffle.partitions", "200")  # Increase for large data
.config("spark.executor.memory", "4g")          # Adjust memory allocation
.config("spark.driver.memory", "2g")
```

### Pandas Pipeline

**Advantages:**
- Good for datasets up to 10GB
- Simpler to debug
- Faster development cycle

### Simple Python Pipeline

**Advantages:**
- Minimal dependencies
- Lightweight and fast for small datasets (<1GB)
- Easy to customize

## Troubleshooting

### Issue: "File not found" error

**Solution:** Ensure the input file exists in the current directory:
```bash
ls -la "Online Retail.xlsx"
```

### Issue: Spark fails to start

**Solution:** Run the smoke test first:
```bash
python spark_smoke_test.py
```

If it fails, check Java installation:
```bash
java -version
```

### Issue: Out of memory (Spark)

**Solution:** Reduce the dataset or increase memory:
```python
.config("spark.executor.memory", "8g")
```

### Issue: Missing dependencies

**Solution:** Reinstall requirements:
```bash
pip install -r requirements.txt --upgrade
```

## Data Quality Metrics

The pipeline generates metrics for:

- **Record Count:** Before and after cleaning
- **Duplicate Records:** Removed count
- **Null Values:** Count by column
- **Invalid Records:** Failed validation
- **Revenue Statistics:** Min, max, average

## Advanced Usage

### Custom Transformations (Spark)

Add custom transformations in the `transform_data()` function:

```python
df = df.filter(col('Revenue') > 0)
df = df.withColumn('Year', year(col('InvoiceDate')))
```

### Running in Cluster Mode

```python
.master("yarn")  # Hadoop YARN
.config("spark.submit.deployMode", "cluster")
```

### Saving to Database

```python
df.write \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://localhost/db") \
    .option("dbtable", "retail_data") \
    .save()
```

## Next Steps

1. **Explore Data:** Analyze the cleaned data for business insights
2. **Build Models:** Use cleaned data for machine learning
3. **Schedule Pipeline:** Set up cron jobs for automated runs
4. **Monitor Quality:** Track data quality metrics over time
5. **Archive Data:** Store cleaned datasets for historical analysis

## Contributing

To extend the pipeline:

1. Add new transformations in the `transform_data()` function
2. Implement new output formats in the `load_data()` function
3. Add validation rules in the validation section
4. Test with sample data first, then production data

## License

This project is provided for educational and research purposes.

## Support

For issues or questions:
1. Check the troubleshooting section
2. Review the inline code documentation
3. Run the smoke test to verify setup
4. Examine sample data format and schema

---

**Last Updated:** November 2025
**Python Version:** 3.7+
**Main Technologies:** PySpark, Pandas, Python 3
