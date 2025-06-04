# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer Processing
# MAGIC ## Credit Card Fraud Detection Pipeline
# MAGIC 
# MAGIC This notebook handles raw data ingestion from Azure Blob Storage into the Bronze layer using Auto Loader.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and Configuration

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import *
import great_expectations as ge
import json
from datetime import datetime
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# COMMAND ----------

# Get parameters from workflow
dbutils.widgets.text("processing_mode", "streaming", "Processing Mode (batch/streaming)")
dbutils.widgets.text("max_files", "1000", "Max Files Per Trigger")
dbutils.widgets.text("environment", "production", "Environment")

processing_mode = dbutils.widgets.get("processing_mode")
max_files = int(dbutils.widgets.get("max_files"))
environment = dbutils.widgets.get("environment")

print(f"Processing Mode: {processing_mode}")
print(f"Max Files Per Trigger: {max_files}")
print(f"Environment: {environment}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load Configuration

# COMMAND ----------

# Load configuration from setup task
config_path = f"/mnt/{environment}/datalake/metadata/config.json"
try:
    config_json = dbutils.fs.head(config_path)
    config = json.loads(config_json)
    
    # Extract configuration values
    AZURE_BLOB_PATH = config["azure_blob_path"]
    BRONZE_PATH = config["bronze_path"]
    BRONZE_CHECKPOINT = config["bronze_checkpoint"]
    DATABASE = config["database"]
    BRONZE_TABLE = config["bronze_table"]
    SCHEMA_PATH = config["schema_path"]
    
    print("Configuration loaded successfully")
    print(f"Source Path: {AZURE_BLOB_PATH}")
    print(f"Target Path: {BRONZE_PATH}")
    print(f"Database: {DATABASE}")
    
except Exception as e:
    print(f"Error loading configuration: {str(e)}")
    # Fallback configuration
    AZURE_BLOB_PATH = f"/mnt/azure-blob/credit-card-transactions"
    BRONZE_PATH = f"/mnt/{environment}/datalake/bronze/credit_card_transactions"
    BRONZE_CHECKPOINT = f"/mnt/{environment}/checkpoints/bronze_credit_card"
    DATABASE = f"credit_card_fraud_{environment}"
    BRONZE_TABLE = "bronze_credit_card_transactions"
    SCHEMA_PATH = f"/mnt/{environment}/schemas/credit_card_transactions"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define Schema and Data Quality Functions

# COMMAND ----------

# Define transaction schema
transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("card_number", StringType(), False),
    StructField("amount", DecimalType(10, 2), False),
    StructField("merchant_code", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("transaction_timestamp", TimestampType(), False),
    StructField("customer_id", StringType(), False),
    StructField("location", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("channel", StringType(), True)
])

print("Schema defined successfully")

# COMMAND ----------

# Data quality validation function
def validate_bronze_data(df):
    """Validate bronze layer data quality using Great Expectations"""
    try:
        # Convert to Great Expectations dataset
        ge_df = ge.dataset.SparkDFDataset(df)
        
        # Define expectations
        results = []
        
        # Check for null transaction IDs
        result1 = ge_df.expect_column_values_to_not_be_null("transaction_id")
        results.append(("transaction_id_not_null", result1.success))
        
        # Check transaction timestamp format
        result2 = ge_df.expect_column_values_to_not_be_null("transaction_timestamp")
        results.append(("transaction_timestamp_not_null", result2.success))
        
        # Check amount is positive
        result3 = ge_df.expect_column_values_to_be_between("amount", min_value=0, max_value=100000)
        results.append(("amount_range_valid", result3.success))
        
        # Check customer ID format
        result4 = ge_df.expect_column_values_to_not_be_null("customer_id")
        results.append(("customer_id_not_null", result4.success))
        
        # Log results
        passed_checks = sum(1 for _, success in results if success)
        total_checks = len(results)
        
        logger.info(f"Data quality validation: {passed_checks}/{total_checks} checks passed")
        
        # Return True if at least 80% of checks pass
        return passed_checks >= (total_checks * 0.8)
        
    except Exception as e:
        logger.error(f"Data quality validation failed: {str(e)}")
        return False

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Bronze Layer Processing Function

# COMMAND ----------

def process_bronze_batch(batch_df, batch_id):
    """Process each bronze layer batch with data quality validation"""
    logger.info(f"Processing bronze batch {batch_id} with {batch_df.count()} records")
    
    start_time = datetime.now()
    
    # Validate data quality
    is_valid = validate_bronze_data(batch_df)
    
    if is_valid:
        try:
            # Write to Delta table
            batch_df.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(f"{DATABASE}.{BRONZE_TABLE}")
            
            # Log success metrics
            end_time = datetime.now()
            processing_time = (end_time - start_time).total_seconds()
            record_count = batch_df.count()
            
            # Log metrics to monitoring table
            metrics_data = [{
                "batch_id": str(batch_id),
                "task_name": "bronze_layer",
                "record_count": record_count,
                "processing_time_seconds": processing_time,
                "data_quality_score": 1.0,
                "status": "success",
                "timestamp": end_time.isoformat(),
                "environment": environment
            }]
            
            spark.createDataFrame(metrics_data).write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(f"{DATABASE}.pipeline_metrics")
            
            logger.info(f"Bronze batch {batch_id} processed successfully in {processing_time:.2f} seconds")
            
        except Exception as e:
            logger.error(f"Failed to write bronze batch {batch_id}: {str(e)}")
            # Write to error table
            error_data = [{
                "batch_id": str(batch_id),
                "task_name": "bronze_layer",
                "error_message": str(e),
                "error_timestamp": datetime.now().isoformat(),
                "environment": environment
            }]
            
            spark.createDataFrame(error_data).write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(f"{DATABASE}.pipeline_errors")
    else:
        # Write failed records to quarantine
        quarantine_path = f"{BRONZE_PATH}_quarantine"
        batch_df.withColumn("quarantine_reason", lit("data_quality_failure")) \
                .withColumn("quarantine_timestamp", current_timestamp()) \
                .write \
                .format("delta") \
                .mode("append") \
                .save(quarantine_path)
        
        logger.warning(f"Bronze batch {batch_id} failed validation - moved to quarantine")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create Database and Tables

# COMMAND ----------

# Create database if not exists
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")

# Create bronze table if not exists
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{BRONZE_TABLE} (
        transaction_id STRING,
        card_number STRING,
        amount DECIMAL(10,2),
        merchant_code STRING,
        merchant_name STRING,
        merchant_category STRING,
        transaction_timestamp TIMESTAMP,
        customer_id STRING,
        location STRING,
        currency STRING,
        transaction_type STRING,
        channel STRING,
        ingestion_timestamp TIMESTAMP,
        source_file STRING,
        batch_id STRING,
        bronze_processed_timestamp TIMESTAMP,
        data_source STRING,
        pipeline_version STRING,
        record_hash STRING
    ) USING DELTA
    LOCATION '{BRONZE_PATH}'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true'
    )
""")

# Create metrics table if not exists
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.pipeline_metrics (
        batch_id STRING,
        task_name STRING,
        record_count BIGINT,
        processing_time_seconds DOUBLE,
        data_quality_score DOUBLE,
        status STRING,
        timestamp STRING,
        environment STRING
    ) USING DELTA
    PARTITIONED BY (task_name, environment)
""")

# Create errors table if not exists
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.pipeline_errors (
        batch_id STRING,
        task_name STRING,
        error_message STRING,
        error_timestamp STRING,
        environment STRING
    ) USING DELTA
    PARTITIONED BY (task_name, environment)
""")

print("Database and tables created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Start Bronze Layer Processing

# COMMAND ----------

if processing_mode == "streaming":
    # Streaming mode - continuous processing
    logger.info("Starting streaming bronze layer processing...")
    
    # Read streaming data from Azure Blob using Auto Loader
    bronze_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.useIncrementalListing", "auto")
        .option("cloudFiles.maxFilesPerTrigger", max_files)
        .option("cloudFiles.includeExistingFiles", "false")
        .schema(transaction_schema)
        .load(AZURE_BLOB_PATH)
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("bronze_processed_timestamp", current_timestamp())
        .withColumn("data_source", lit("azure_blob_batch"))
        .withColumn("pipeline_version", lit("v1.0"))
        .withColumn("record_hash", sha2(concat_ws("|", col("transaction_id"), col("card_number"), col("amount")), 256))
    )
    
    # Process batch
    if bronze_df.count() > 0:
        process_bronze_batch(bronze_df, "batch_001")
        logger.info("Bronze layer batch processing completed")
    else:
        logger.info("No new files to process")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validation and Health Check

# COMMAND ----------

# Check bronze layer data
bronze_count = spark.sql(f"""
    SELECT COUNT(*) as record_count 
    FROM {DATABASE}.{BRONZE_TABLE} 
    WHERE bronze_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
""").collect()[0][0]

print(f"Records processed in bronze layer (last hour): {bronze_count}")

# Check data quality metrics
quality_metrics = spark.sql(f"""
    SELECT 
        AVG(data_quality_score) as avg_quality_score,
        COUNT(*) as batch_count,
        SUM(record_count) as total_records
    FROM {DATABASE}.pipeline_metrics 
    WHERE task_name = 'bronze_layer' 
    AND timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0]

print(f"Average data quality score: {quality_metrics[0]:.3f}")
print(f"Batches processed: {quality_metrics[1]}")
print(f"Total records: {quality_metrics[2]}")

# Check for errors
error_count = spark.sql(f"""
    SELECT COUNT(*) as error_count 
    FROM {DATABASE}.pipeline_errors 
    WHERE task_name = 'bronze_layer' 
    AND error_timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0][0]

if error_count > 0:
    print(f"⚠️  {error_count} errors found in the last 24 hours")
    # Show recent errors
    spark.sql(f"""
        SELECT error_message, error_timestamp 
        FROM {DATABASE}.pipeline_errors 
        WHERE task_name = 'bronze_layer' 
        AND error_timestamp >= date_sub(current_timestamp(), 1)
        ORDER BY error_timestamp DESC
        LIMIT 5
    """).show(truncate=False)
else:
    print("✅ No errors found in the last 24 hours")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Output Results for Next Task

# COMMAND ----------

# Store results for downstream tasks
results = {
    "bronze_records_processed": bronze_count,
    "data_quality_score": float(quality_metrics[0]) if quality_metrics[0] else 0.0,
    "processing_status": "success" if error_count == 0 else "with_errors",
    "bronze_table": f"{DATABASE}.{BRONZE_TABLE}",
    "completion_timestamp": datetime.now().isoformat()
}

# Save results
dbutils.fs.put(
    f"/mnt/{environment}/datalake/metadata/bronze_results.json",
    json.dumps(results),
    overwrite=True
)

print("Bronze layer processing completed successfully!")
print(f"Results: {json.dumps(results, indent=2)}")name())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("bronze_processed_timestamp", current_timestamp())
        .withColumn("data_source", lit("azure_blob_autoloader"))
        .withColumn("pipeline_version", lit("v1.0"))
        .withColumn("record_hash", sha2(concat_ws("|", col("transaction_id"), col("card_number"), col("amount")), 256))
    )
    
    # Start streaming query
    bronze_query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .option("mergeSchema", "true")
        .trigger(processingTime="30 seconds")
        .foreachBatch(process_bronze_batch)
        .queryName("bronze_layer_streaming")
        .start()
    )
    
    # For notebook execution in workflow, we'll run for a limited time
    import time
    time.sleep(300)  # Run for 5 minutes
    bronze_query.stop()
    
    logger.info("Bronze layer streaming completed")

else:
    # Batch mode - process all available files
    logger.info("Starting batch bronze layer processing...")
    
    # Read batch data
    bronze_df = (
        spark.read
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .schema(transaction_schema)
        .load(AZURE_BLOB_PATH)
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_