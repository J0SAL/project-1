# PySpark Code for Reading Databricks Tables and Working with DataFrames
# Complete examples for various scenarios

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import *
import logging

# Initialize Spark Session (automatically available in Databricks)
# This is optional in Databricks as 'spark' is pre-initialized
spark = SparkSession.builder \
    .appName("DatabricksTableReader") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# =============================================================================
# 1. BASIC TABLE READING METHODS
# =============================================================================

def read_table_basic(database_name, table_name):
    """
    Basic method to read a Databricks table using table name
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        DataFrame: Spark DataFrame containing the table data
    """
    try:
        # Method 1: Using spark.table() - Most common
        df = spark.table(f"{database_name}.{table_name}")
        
        logger.info(f"Successfully read table: {database_name}.{table_name}")
        logger.info(f"Row count: {df.count()}")
        logger.info(f"Schema: {df.schema}")
        
        return df
        
    except Exception as e:
        logger.error(f"Error reading table {database_name}.{table_name}: {str(e)}")
        raise

def read_table_with_sql(database_name, table_name):
    """
    Read table using SQL query
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        DataFrame: Spark DataFrame containing the table data
    """
    try:
        # Method 2: Using spark.sql()
        df = spark.sql(f"SELECT * FROM {database_name}.{table_name}")
        
        logger.info(f"Successfully read table using SQL: {database_name}.{table_name}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading table with SQL: {str(e)}")
        raise

def read_delta_table_direct(table_path):
    """
    Read Delta table directly from path
    
    Args:
        table_path (str): Path to the Delta table
    
    Returns:
        DataFrame: Spark DataFrame containing the Delta table data
    """
    try:
        # Method 3: Reading Delta table from path
        df = spark.read.format("delta").load(table_path)
        
        logger.info(f"Successfully read Delta table from path: {table_path}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading Delta table from path: {str(e)}")
        raise

# =============================================================================
# 2. ADVANCED TABLE READING WITH FILTERS AND OPTIMIZATIONS
# =============================================================================

def read_table_with_filters(database_name, table_name, filter_conditions=None, 
                           columns=None, limit=None):
    """
    Read table with filters, column selection, and limits
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
        filter_conditions (str): WHERE clause conditions
        columns (list): List of columns to select
        limit (int): Number of rows to limit
    
    Returns:
        DataFrame: Filtered Spark DataFrame
    """
    try:
        # Start with base table
        df = spark.table(f"{database_name}.{table_name}")
        
        # Apply column selection if specified
        if columns:
            df = df.select(*columns)
            logger.info(f"Selected columns: {columns}")
        
        # Apply filters if specified
        if filter_conditions:
            df = df.filter(filter_conditions)
            logger.info(f"Applied filter: {filter_conditions}")
        
        # Apply limit if specified
        if limit:
            df = df.limit(limit)
            logger.info(f"Limited to {limit} rows")
        
        logger.info(f"Final DataFrame count: {df.count()}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading table with filters: {str(e)}")
        raise

def read_table_with_time_filter(database_name, table_name, date_column, 
                               days_back=7, start_date=None, end_date=None):
    """
    Read table with time-based filtering
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
        date_column (str): Name of the date/timestamp column
        days_back (int): Number of days to look back from current date
        start_date (str): Start date in 'YYYY-MM-DD' format
        end_date (str): End date in 'YYYY-MM-DD' format
    
    Returns:
        DataFrame: Time-filtered Spark DataFrame
    """
    try:
        df = spark.table(f"{database_name}.{table_name}")
        
        if start_date and end_date:
            # Use specific date range
            df = df.filter(
                (col(date_column) >= lit(start_date)) & 
                (col(date_column) <= lit(end_date))
            )
            logger.info(f"Filtered data between {start_date} and {end_date}")
        else:
            # Use days back from current date
            df = df.filter(
                col(date_column) >= date_sub(current_date(), days_back)
            )
            logger.info(f"Filtered data for last {days_back} days")
        
        logger.info(f"Time-filtered DataFrame count: {df.count()}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading table with time filter: {str(e)}")
        raise

def read_table_with_partition_filter(database_name, table_name, partition_filters):
    """
    Read table with partition pruning for better performance
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
        partition_filters (dict): Dictionary of partition column filters
    
    Returns:
        DataFrame: Partition-filtered Spark DataFrame
    """
    try:
        # Build filter conditions for partitions
        filter_conditions = []
        for partition_col, partition_values in partition_filters.items():
            if isinstance(partition_values, list):
                condition = col(partition_col).isin(partition_values)
            else:
                condition = col(partition_col) == partition_values
            filter_conditions.append(condition)
        
        # Combine all filter conditions
        if filter_conditions:
            combined_filter = filter_conditions[0]
            for condition in filter_conditions[1:]:
                combined_filter = combined_filter & condition
        
        df = spark.table(f"{database_name}.{table_name}").filter(combined_filter)
        
        logger.info(f"Applied partition filters: {partition_filters}")
        logger.info(f"Partition-filtered DataFrame count: {df.count()}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading table with partition filter: {str(e)}")
        raise

# =============================================================================
# 3. WORKING WITH DELTA TABLES
# =============================================================================

def read_delta_table_with_version(database_name, table_name, version=None, timestamp=None):
    """
    Read Delta table at specific version or timestamp (Time Travel)
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the Delta table
        version (int): Specific version number to read
        timestamp (str): Timestamp in 'YYYY-MM-DD HH:MM:SS' format
    
    Returns:
        DataFrame: Delta table at specified version/timestamp
    """
    try:
        if version is not None:
            # Read specific version
            df = spark.read.format("delta").option("versionAsOf", version).table(f"{database_name}.{table_name}")
            logger.info(f"Read Delta table at version {version}")
        elif timestamp is not None:
            # Read at specific timestamp
            df = spark.read.format("delta").option("timestampAsOf", timestamp).table(f"{database_name}.{table_name}")
            logger.info(f"Read Delta table at timestamp {timestamp}")
        else:
            # Read latest version
            df = spark.table(f"{database_name}.{table_name}")
            logger.info("Read latest version of Delta table")
        
        return df
        
    except Exception as e:
        logger.error(f"Error reading Delta table with version/timestamp: {str(e)}")
        raise

def read_delta_table_changes(database_name, table_name, start_version, end_version=None):
    """
    Read Delta table changes between versions (Change Data Feed)
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the Delta table
        start_version (int): Starting version number
        end_version (int): Ending version number (optional)
    
    Returns:
        DataFrame: Change data feed DataFrame
    """
    try:
        if end_version:
            df = spark.read.format("delta") \
                .option("readChangeFeed", "true") \
                .option("startingVersion", start_version) \
                .option("endingVersion", end_version) \
                .table(f"{database_name}.{table_name}")
        else:
            df = spark.read.format("delta") \
                .option("readChangeFeed", "true") \
                .option("startingVersion", start_version) \
                .table(f"{database_name}.{table_name}")
        
        logger.info(f"Read change data feed from version {start_version} to {end_version or 'latest'}")
        return df
        
    except Exception as e:
        logger.error(f"Error reading Delta table changes: {str(e)}")
        raise

# =============================================================================
# 4. STREAMING DATA READS
# =============================================================================

def read_table_as_stream(database_name, table_name, checkpoint_location=None):
    """
    Read table as streaming DataFrame
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
        checkpoint_location (str): Checkpoint location for streaming
    
    Returns:
        DataFrame: Streaming DataFrame
    """
    try:
        # Read as stream
        df = spark.readStream.table(f"{database_name}.{table_name}")
        
        logger.info(f"Created streaming DataFrame from {database_name}.{table_name}")
        logger.info(f"Is streaming: {df.isStreaming}")
        
        return df
        
    except Exception as e:
        logger.error(f"Error creating streaming DataFrame: {str(e)}")
        raise

def read_delta_stream_with_options(database_name, table_name, options=None):
    """
    Read Delta table as stream with advanced options
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the Delta table
        options (dict): Streaming options
    
    Returns:
        DataFrame: Streaming DataFrame with options
    """
    try:
        stream_reader = spark.readStream.format("delta")
        
        # Apply options if provided
        if options:
            for key, value in options.items():
                stream_reader = stream_reader.option(key, value)
        
        df = stream_reader.table(f"{database_name}.{table_name}")
        
        logger.info(f"Created streaming DataFrame with options: {options}")
        return df
        
    except Exception as e:
        logger.error(f"Error creating streaming DataFrame with options: {str(e)}")
        raise

# =============================================================================
# 5. TABLE METADATA AND INSPECTION
# =============================================================================

def inspect_table_metadata(database_name, table_name):
    """
    Inspect table metadata and properties
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        dict: Table metadata information
    """
    try:
        # Get table metadata
        table_info = spark.sql(f"DESCRIBE EXTENDED {database_name}.{table_name}").collect()
        
        # Get table schema
        df = spark.table(f"{database_name}.{table_name}")
        schema = df.schema
        
        # Get table statistics
        stats = spark.sql(f"DESCRIBE TABLE {database_name}.{table_name}").collect()
        
        # Compile metadata
        metadata = {
            "table_name": f"{database_name}.{table_name}",
            "schema": schema,
            "row_count": df.count(),
            "column_count": len(df.columns),
            "columns": df.columns,
            "data_types": df.dtypes,
            "table_info": table_info,
            "statistics": stats
        }
        
        logger.info(f"Table metadata collected for {database_name}.{table_name}")
        return metadata
        
    except Exception as e:
        logger.error(f"Error inspecting table metadata: {str(e)}")
        raise

def show_table_partitions(database_name, table_name):
    """
    Show table partitions information
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        DataFrame: Partition information
    """
    try:
        partitions_df = spark.sql(f"SHOW PARTITIONS {database_name}.{table_name}")
        
        logger.info(f"Table partitions for {database_name}.{table_name}:")
        partitions_df.show(truncate=False)
        
        return partitions_df
        
    except Exception as e:
        logger.error(f"Error showing table partitions: {str(e)}")
        raise

# =============================================================================
# 6. PRACTICAL EXAMPLES AND USE CASES
# =============================================================================

def example_credit_card_fraud_pipeline():
    """
    Example: Reading credit card fraud detection tables
    """
    logger.info("=== Credit Card Fraud Detection Pipeline Example ===")
    
    database = "credit_card_fraud_production"
    
    # 1. Read Bronze layer data (last 24 hours)
    bronze_df = read_table_with_time_filter(
        database_name=database,
        table_name="bronze_credit_card_transactions",
        date_column="ingestion_timestamp",
        days_back=1
    )
    
    print("Bronze Layer Sample:")
    bronze_df.select("transaction_id", "amount", "merchant_code", "ingestion_timestamp").show(5)
    
    # 2. Read Silver layer with risk filtering
    silver_df = read_table_with_filters(
        database_name=database,
        table_name="silver_credit_card_transactions",
        filter_conditions="preliminary_risk_score > 0.5",
        columns=["customer_id", "transaction_id", "amount", "preliminary_risk_score", "country_code"]
    )
    
    print("High Risk Silver Layer Transactions:")
    silver_df.show(10)
    
    # 3. Read Gold layer patterns
    gold_df = read_table_basic(database, "gold_transaction_patterns")
    
    print("Gold Layer Risk Summary:")
    gold_df.groupBy("risk_category").agg(
        count("*").alias("pattern_count"),
        avg("risk_score").alias("avg_risk_score")
    ).show()
    
    # 4. Read fraud alerts
    alerts_df = read_table_with_time_filter(
        database_name=database,
        table_name="fraud_alerts",
        date_column="alert_timestamp",
        days_back=1
    )
    
    print("Recent Fraud Alerts:")
    alerts_df.show(5, truncate=False)

def example_delta_table_operations():
    """
    Example: Advanced Delta table operations
    """
    logger.info("=== Delta Table Operations Example ===")
    
    database = "credit_card_fraud_production"
    table = "silver_credit_card_transactions"
    
    # 1. Read current version
    current_df = read_delta_table_with_version(database, table)
    print(f"Current version count: {current_df.count()}")
    
    # 2. Read previous version (Time Travel)
    try:
        previous_df = read_delta_table_with_version(database, table, version=0)
        print(f"Version 0 count: {previous_df.count()}")
    except:
        print("Version 0 not available")
    
    # 3. Read changes (if Change Data Feed is enabled)
    try:
        changes_df = read_delta_table_changes(database, table, start_version=0)
        print("Change Data Feed:")
        changes_df.select("_change_type", "_commit_version", "customer_id").show(5)
    except:
        print("Change Data Feed not enabled or no changes available")

def example_streaming_operations():
    """
    Example: Streaming operations
    """
    logger.info("=== Streaming Operations Example ===")
    
    database = "credit_card_fraud_production"
    
    # 1. Create streaming DataFrame
    streaming_df = read_table_as_stream(database, "bronze_credit_card_transactions")
    
    # 2. Apply transformations
    processed_stream = streaming_df.select(
        "transaction_id",
        "amount",
        "customer_id",
        "transaction_timestamp"
    ).filter(col("amount") > 100)
    
    # 3. Start streaming query (example - would run continuously)
    logger.info("Streaming DataFrame created - ready for writeStream operations")
    logger.info(f"Schema: {processed_stream.schema}")

def example_performance_optimized_read():
    """
    Example: Performance-optimized table reading
    """
    logger.info("=== Performance Optimized Reading Example ===")
    
    database = "credit_card_fraud_production"
    table = "silver_credit_card_transactions"
    
    # 1. Read with partition pruning
    partition_filters = {
        "transaction_day": [1, 2, 3],  # Monday, Tuesday, Wednesday
        "country_code": "US"
    }
    
    optimized_df = read_table_with_partition_filter(
        database_name=database,
        table_name=table,
        partition_filters=partition_filters
    )
    
    # 2. Cache frequently accessed data
    optimized_df.cache()
    
    # 3. Show execution plan
    print("Optimized Execution Plan:")
    optimized_df.explain(True)
    
    return optimized_df

# =============================================================================
# 7. UTILITY FUNCTIONS
# =============================================================================

def list_available_tables(database_name=None):
    """
    List all available tables in database or all databases
    
    Args:
        database_name (str): Name of specific database (optional)
    
    Returns:
        DataFrame: Available tables
    """
    try:
        if database_name:
            tables_df = spark.sql(f"SHOW TABLES IN {database_name}")
        else:
            tables_df = spark.sql("SHOW TABLES")
        
        print("Available Tables:")
        tables_df.show(50, truncate=False)
        
        return tables_df
        
    except Exception as e:
        logger.error(f"Error listing tables: {str(e)}")
        raise

def check_table_exists(database_name, table_name):
    """
    Check if table exists
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        bool: True if table exists, False otherwise
    """
    try:
        spark.table(f"{database_name}.{table_name}")
        return True
    except:
        return False

def get_table_size(database_name, table_name):
    """
    Get table size information
    
    Args:
        database_name (str): Name of the database
        table_name (str): Name of the table
    
    Returns:
        dict: Table size information
    """
    try:
        # Get row count
        df = spark.table(f"{database_name}.{table_name}")
        row_count = df.count()
        
        # Get table details
        table_details = spark.sql(f"DESCRIBE DETAIL {database_name}.{table_name}").collect()[0]
        
        size_info = {
            "row_count": row_count,
            "size_in_bytes": table_details["sizeInBytes"] if "sizeInBytes" in table_details.asDict() else "Unknown",
            "num_files": table_details["numFiles"] if "numFiles" in table_details.asDict() else "Unknown"
        }
        
        logger.info(f"Table size info: {size_info}")
        return size_info
        
    except Exception as e:
        logger.error(f"Error getting table size: {str(e)}")
        raise

# =============================================================================
# 8. MAIN EXECUTION EXAMPLES
# =============================================================================

if __name__ == "__main__":
    # Example usage
    
    # Basic table reading
    print("=== Basic Table Reading ===")
    df = read_table_basic("credit_card_fraud_production", "bronze_credit_card_transactions")
    df.show(5)
    
    # Advanced filtering
    print("\n=== Advanced Filtering ===")
    filtered_df = read_table_with_filters(
        database_name="credit_card_fraud_production",
        table_name="silver_credit_card_transactions",
        filter_conditions="amount > 1000 AND country_code = 'US'",
        columns=["transaction_id", "amount", "customer_id", "country_code"],
        limit=10
    )
    filtered_df.show()
    
    # Table metadata inspection
    print("\n=== Table Metadata ===")
    metadata = inspect_table_metadata("credit_card_fraud_production", "bronze_credit_card_transactions")
    print(f"Table has {metadata['row_count']} rows and {metadata['column_count']} columns")
    print(f"Columns: {metadata['columns']}")
    
    # List available tables
    print("\n=== Available Tables ===")
    list_available_tables("credit_card_fraud_production")
    
    # Run example pipelines
    example_credit_card_fraud_pipeline()
    example_delta_table_operations()
    example_streaming_operations()
    
    logger.info("All examples completed successfully!")