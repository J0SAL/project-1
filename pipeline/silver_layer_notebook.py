# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer Processing
# MAGIC ## Credit Card Fraud Detection Pipeline
# MAGIC 
# MAGIC This notebook processes data from Bronze to Silver layer with data cleaning, standardization, and enhanced validation.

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
import re

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# COMMAND ----------

# Get parameters from workflow
dbutils.widgets.text("processing_mode", "batch", "Processing Mode (batch/streaming)")
dbutils.widgets.text("environment", "production", "Environment")
dbutils.widgets.text("data_quality_threshold", "0.8", "Data Quality Threshold")

processing_mode = dbutils.widgets.get("processing_mode")
environment = dbutils.widgets.get("environment")
quality_threshold = float(dbutils.widgets.get("data_quality_threshold"))

print(f"Processing Mode: {processing_mode}")
print(f"Environment: {environment}")
print(f"Data Quality Threshold: {quality_threshold}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load Configuration and Bronze Results

# COMMAND ----------

# Load configuration
config_path = f"/mnt/{environment}/datalake/metadata/config.json"
config_json = dbutils.fs.head(config_path)
config = json.loads(config_json)

# Load bronze layer results
bronze_results_path = f"/mnt/{environment}/datalake/metadata/bronze_results.json"
bronze_results_json = dbutils.fs.head(bronze_results_path)
bronze_results = json.loads(bronze_results_json)

# Extract configuration values
SILVER_PATH = config["silver_path"]
SILVER_CHECKPOINT = config["silver_checkpoint"]
DATABASE = config["database"]
BRONZE_TABLE = config["bronze_table"]
SILVER_TABLE = config["silver_table"]

print("Configuration loaded successfully")
print(f"Bronze records available: {bronze_results['bronze_records_processed']}")
print(f"Bronze data quality score: {bronze_results['data_quality_score']:.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Enhanced Data Quality Validation

# COMMAND ----------

class SilverDataQualityValidator:
    """Enhanced data quality validator for silver layer"""
    
    @staticmethod
    def validate_silver_data(df):
        """Comprehensive validation for silver layer data"""
        try:
            ge_df = ge.dataset.SparkDFDataset(df)
            results = []
            
            # Credit card number format validation (16 digits)
            result1 = ge_df.expect_column_values_to_match_regex(
                "card_number", 
                regex=r"^[0-9]{16}$"
            )
            results.append(("card_number_format", result1.success))
            
            # Amount validation (positive and reasonable range)
            result2 = ge_df.expect_column_values_to_be_between(
                "amount", min_value=0.01, max_value=50000
            )
            results.append(("amount_range", result2.success))
            
            # Transaction type validation
            valid_types = ["PURCHASE", "REFUND", "WITHDRAWAL", "TRANSFER", "PAYMENT", "ATM"]
            result3 = ge_df.expect_column_values_to_be_in_set(
                "transaction_type", valid_types
            )
            results.append(("transaction_type_valid", result3.success))
            
            # Currency code validation (3 characters)
            result4 = ge_df.expect_column_values_to_match_regex(
                "currency_std", 
                regex=r"^[A-Z]{3}$"
            )
            results.append(("currency_format", result4.success))
            
            # Merchant code validation
            result5 = ge_df.expect_column_values_to_not_be_null("merchant_code")
            results.append(("merchant_code_not_null", result5.success))
            
            # Customer ID format validation
            result6 = ge_df.expect_column_values_to_match_regex(
                "customer_id",
                regex=r"^CUST[0-9]{8}$"
            )
            results.append(("customer_id_format", result6.success))
            
            # Timestamp validation (not in future, not too old)
            current_time = datetime.now()
            result7 = ge_df.expect_column_values_to_be_between(
                "transaction_timestamp",
                min_value=current_time.replace(year=current_time.year-2),
                max_value=current_time
            )
            results.append(("timestamp_reasonable", result7.success))
            
            # Calculate overall quality score
            passed_checks = sum(1 for _, success in results if success)
            total_checks = len(results)
            quality_score = passed_checks / total_checks
            
            logger.info(f"Silver layer validation: {passed_checks}/{total_checks} checks passed")
            logger.info(f"Quality score: {quality_score:.3f}")
            
            # Return validation results
            return {
                "is_valid": quality_score >= quality_threshold,
                "quality_score": quality_score,
                "passed_checks": passed_checks,
                "total_checks": total_checks,
                "details": dict(results)
            }
            
        except Exception as e:
            logger.error(f"Silver layer validation failed: {str(e)}")
            return {
                "is_valid": False,
                "quality_score": 0.0,
                "passed_checks": 0,
                "total_checks": 0,
                "details": {"validation_error": str(e)}
            }

# Initialize validator
validator = SilverDataQualityValidator()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Data Cleaning and Standardization Functions

# COMMAND ----------

def clean_and_standardize_data(df):
    """Apply comprehensive data cleaning and standardization"""
    
    logger.info("Starting data cleaning and standardization...")
    
    # Data cleaning and standardization
    silver_cleaned = (
        df
        .filter(col("transaction_id").isNotNull())
        .filter(col("amount") > 0)
        .filter(col("transaction_timestamp").isNotNull())
        .withColumns({
            # Standardize and mask card number for security
            "card_number_masked": concat(
                lit("****-****-****-"),
                expr("substr(card_number, -4, 4)")
            ),
            
            # Standardize currency
            "currency_std": upper(coalesce(col("currency"), lit("USD"))),
            
            # Clean and standardize merchant name
            "merchant_name_clean": regexp_replace(
                upper(trim(col("merchant_name"))), 
                r"[^A-Z0-9\s]", ""
            ),
            
            # Standardize transaction type
            "transaction_type_std": upper(trim(col("transaction_type"))),
            
            # Clean location data
            "location_clean": regexp_replace(
                upper(trim(col("location"))),
                r"[^A-Z0-9\s,]", ""
            ),
            
            # Add derived risk indicators
            "is_weekend": dayofweek(col("transaction_timestamp")).isin([1, 7]),
            "is_night_time": hour(col("transaction_timestamp")).between(22, 6),
            "is_business_hours": hour(col("transaction_timestamp")).between(9, 17),
            
            # Amount categorization
            "amount_bucket": case()
                .when(col("amount") < 10, "micro")
                .when(col("amount") < 100, "small")
                .when(col("amount") < 1000, "medium")
                .when(col("amount") < 10000, "large")
                .otherwise("xlarge"),
            
            # Transaction timing features
            "transaction_hour": hour(col("transaction_timestamp")),
            "transaction_day": dayofweek(col("transaction_timestamp")),
            "transaction_month": month(col("transaction_timestamp")),
            
            # Processing metadata
            "silver_processed_timestamp": current_timestamp(),
            "data_lineage": lit("bronze_to_silver_v1.0")
        })
    )
    
    # Add geographic enrichment
    silver_enriched = silver_cleaned.withColumns({
        # Extract country code from location
        "country_code": regexp_extract(col("location_clean"), r"([A-Z]{2})$", 1),
        
        # Risk indicators based on geography
        "is_high_risk_country": col("country_code").isin([
            "RU", "CN", "NG", "PK", "BD", "MM", "AF"
        ]),
        
        # Merchant category risk scoring
        "merchant_risk_category": case()
            .when(col("merchant_category").isin([
                "GAMBLING", "ADULT_ENTERTAINMENT", "CRYPTOCURRENCY"
            ]), "HIGH")
            .when(col("merchant_category").isin([
                "GAS_STATIONS", "GROCERY", "RESTAURANTS"
            ]), "LOW")
            .otherwise("MEDIUM"),
        
        # Channel risk scoring
        "channel_risk_score": case()
            .when(col("channel") == "ONLINE", 0.7)
            .when(col("channel") == "ATM", 0.5)
            .when(col("channel") == "POS", 0.3)
            .when(col("channel") == "MOBILE", 0.6)
            .otherwise(0.4)
    })
    
    # Add velocity indicators (transactions per customer per hour)
    window_spec = Window.partitionBy("customer_id").orderBy("transaction_timestamp").rangeBetween(-3600, 0)
    
    silver_with_velocity = silver_enriched.withColumns({
        "transactions_last_hour": count("*").over(window_spec),
        "amount_last_hour": sum("amount").over(window_spec),
        "unique_merchants_last_hour": countDistinct("merchant_code").over(window_spec)
    })
    
    # Calculate preliminary risk score
    silver_final = silver_with_velocity.withColumn(
        "preliminary_risk_score",
        (
            # Amount risk (30%)
            (case()
                .when(col("amount") > 5000, 1.0)
                .when(col("amount") > 1000, 0.6)
                .when(col("amount") > 100, 0.3)
                .otherwise(0.1)
            ) * 0.3 +
            
            # Velocity risk (25%)
            (case()
                .when(col("transactions_last_hour") > 10, 1.0)
                .when(col("transactions_last_hour") > 5, 0.7)
                .when(col("transactions_last_hour") > 2, 0.4)
                .otherwise(0.1)
            ) * 0.25 +
            
            # Geographic risk (20%)
            (case()
                .when(col("is_high_risk_country"), 0.9)
                .otherwise(0.1)
            ) * 0.2 +
            
            # Temporal risk (15%)
            (case()
                .when(col("is_night_time") & ~col("is_business_hours"), 0.8)
                .when(col("is_weekend"), 0.4)
                .otherwise(0.1)
            ) * 0.15 +
            
            # Channel risk (10%)
            col("channel_risk_score") * 0.1
        )
    )
    
    logger.info("Data cleaning and standardization completed")
    return silver_final

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Silver Layer Processing Function

# COMMAND ----------

def process_silver_batch(batch_df, batch_id):
    """Process each silver layer batch with enhanced data quality validation"""
    logger.info(f"Processing silver batch {batch_id} with {batch_df.count()} records")
    
    start_time = datetime.now()
    
    # Apply data cleaning and standardization
    cleaned_df = clean_and_standardize_data(batch_df)
    
    # Validate data quality
    validation_results = validator.validate_silver_data(cleaned_df)
    
    if validation_results["is_valid"]:
        try:
            # Separate high and low quality records
            high_quality_df = cleaned_df.filter(col("preliminary_risk_score") >= 0.0)  # All records for now
            
            # Write high-quality records to Silver table
            high_quality_df.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(f"{DATABASE}.{SILVER_TABLE}")
            
            # Log success metrics
            end_time = datetime.now()
            processing_time = (end_time - start_time).total_seconds()
            record_count = high_quality_df.count()
            
            # Log metrics
            metrics_data = [{
                "batch_id": str(batch_id),
                "task_name": "silver_layer",
                "record_count": record_count,
                "processing_time_seconds": processing_time,
                "data_quality_score": validation_results["quality_score"],
                "status": "success",
                "timestamp": end_time.isoformat(),
                "environment": environment,
                "validation_details": json.dumps(validation_results["details"])
            }]
            
            spark.createDataFrame(metrics_data).write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(f"{DATABASE}.pipeline_metrics")
            
            logger.info(f"Silver batch {batch_id} processed successfully in {processing_time:.2f} seconds")
            logger.info(f"Quality score: {validation_results['quality_score']:.3f}")
            
        except Exception as e:
            logger.error(f"Failed to write silver batch {batch_id}: {str(e)}")
            
            # Log error
            error_data = [{
                "batch_id": str(batch_id),
                "task_name": "silver_layer",
                "error_message": str(e),
                "error_timestamp": datetime.now().isoformat(),
                "environment": environment
            }]
            
            spark.createDataFrame(error_data).write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(f"{DATABASE}.pipeline_errors")
                
    else:
        # Write failed records to review queue
        review_path = f"{SILVER_PATH}_review"
        batch_df.withColumn("review_reason", lit("data_quality_failure")) \
                .withColumn("quality_score", lit(validation_results["quality_score"])) \
                .withColumn("review_timestamp", current_timestamp()) \
                .write \
                .format("delta") \
                .mode("append") \
                .save(review_path)
        
        logger.warning(f"Silver batch {batch_id} failed validation - moved to review queue")
        logger.warning(f"Quality score: {validation_results['quality_score']:.3f} (threshold: {quality_threshold})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create Silver Table

# COMMAND ----------

# Create silver table if not exists
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{SILVER_TABLE} (
        transaction_id STRING,
        card_number STRING,
        card_number_masked STRING,
        amount DECIMAL(10,2),
        merchant_code STRING,
        merchant_name STRING,
        merchant_name_clean STRING,
        merchant_category STRING,
        merchant_risk_category STRING,
        transaction_timestamp TIMESTAMP,
        transaction_type STRING,
        transaction_type_std STRING,
        customer_id STRING,
        location STRING,
        location_clean STRING,
        country_code STRING,
        currency STRING,
        currency_std STRING,
        channel STRING,
        channel_risk_score DOUBLE,
        is_weekend BOOLEAN,
        is_night_time BOOLEAN,
        is_business_hours BOOLEAN,
        is_high_risk_country BOOLEAN,
        amount_bucket STRING,
        transaction_hour INT,
        transaction_day INT,
        transaction_month INT,
        transactions_last_hour BIGINT,
        amount_last_hour DECIMAL(15,2),
        unique_merchants_last_hour BIGINT,
        preliminary_risk_score DOUBLE,
        silver_processed_timestamp TIMESTAMP,
        data_lineage STRING,
        ingestion_timestamp TIMESTAMP,
        source_file STRING,
        batch_id STRING,
        bronze_processed_timestamp TIMESTAMP
    ) USING DELTA
    LOCATION '{SILVER_PATH}'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true'
    )
""")

print("Silver table created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Start Silver Layer Processing

# COMMAND ----------

if processing_mode == "streaming":
    # Streaming mode
    logger.info("Starting streaming silver layer processing...")
    
    silver_df = (
        spark.readStream
        .format("delta")
        .table(f"{DATABASE}.{BRONZE_TABLE}")
        .filter(col("bronze_processed_timestamp") >= lit(bronze_results["completion_timestamp"]))
    )
    
    # Start streaming query
    silver_query = (
        silver_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime="60 seconds")
        .foreachBatch(process_silver_batch)
        .queryName("silver_layer_streaming")
        .start()
    )
    
    # Run for limited time in workflow
    import time
    time.sleep(300)  # Run for 5 minutes
    silver_query.stop()
    
    logger.info("Silver layer streaming completed")

else:
    # Batch mode
    logger.info("Starting batch silver layer processing...")
    
    # Read new data from bronze layer
    silver_df = spark.sql(f"""
        SELECT * FROM {DATABASE}.{BRONZE_TABLE}
        WHERE bronze_processed_timestamp >= '{bronze_results["completion_timestamp"]}'
    """)
    
    if silver_df.count() > 0:
        process_silver_batch(silver_df, "silver_batch_001")
        logger.info("Silver layer batch processing completed")
    else:
        logger.info("No new data to process from bronze layer")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validation and Health Check

# COMMAND ----------

# Check silver layer data
silver_count = spark.sql(f"""
    SELECT COUNT(*) as record_count 
    FROM {DATABASE}.{SILVER_TABLE} 
    WHERE silver_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
""").collect()[0][0]

print(f"Records processed in silver layer (last hour): {silver_count}")

# Check data quality distribution
quality_distribution = spark.sql(f"""
    SELECT 
        AVG(preliminary_risk_score) as avg_risk_score,
        MIN(preliminary_risk_score) as min_risk_score,
        MAX(preliminary_risk_score) as max_risk_score,
        COUNT(CASE WHEN preliminary_risk_score > 0.7 THEN 1 END) as high_risk_count,
        COUNT(CASE WHEN preliminary_risk_score BETWEEN 0.3 AND 0.7 THEN 1 END) as medium_risk_count,
        COUNT(CASE WHEN preliminary_risk_score < 0.3 THEN 1 END) as low_risk_count
    FROM {DATABASE}.{SILVER_TABLE}
    WHERE silver_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
""").collect()[0]

print("Risk Score Distribution:")
print(f"  Average: {quality_distribution[0]:.3f}")
print(f"  Range: {quality_distribution[1]:.3f} - {quality_distribution[2]:.3f}")
print(f"  High Risk (>0.7): {quality_distribution[3]}")
print(f"  Medium Risk (0.3-0.7): {quality_distribution[4]}")
print(f"  Low Risk (<0.3): {quality_distribution[5]}")

# Check processing metrics
processing_metrics = spark.sql(f"""
    SELECT 
        AVG(data_quality_score) as avg_quality_score,
        COUNT(*) as batch_count,
        SUM(record_count) as total_records,
        AVG(processing_time_seconds) as avg_processing_time
    FROM {DATABASE}.pipeline_metrics 
    WHERE task_name = 'silver_layer' 
    AND timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0]

print(f"Processing Metrics (Last 24 Hours):")
print(f"  Average Quality Score: {processing_metrics[0]:.3f}")
print(f"  Batches Processed: {processing_metrics[1]}")
print(f"  Total Records: {processing_metrics[2]}")
print(f"  Average Processing Time: {processing_metrics[3]:.2f} seconds")

# Check for errors
error_count = spark.sql(f"""
    SELECT COUNT(*) as error_count 
    FROM {DATABASE}.pipeline_errors 
    WHERE task_name = 'silver_layer' 
    AND error_timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0][0]

if error_count > 0:
    print(f"⚠️  {error_count} errors found in the last 24 hours")
else:
    print("✅ No errors found in the last 24 hours")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Output Results for Next Task

# COMMAND ----------

# Store results for downstream tasks
results = {
    "silver_records_processed": silver_count,
    "avg_risk_score": float(quality_distribution[0]) if quality_distribution[0] else 0.0,
    "high_risk_transactions": quality_distribution[3],
    "data_quality_score": float(processing_metrics[0]) if processing_metrics[0] else 0.0,
    "processing_status": "success" if error_count == 0 else "with_errors",
    "silver_table": f"{DATABASE}.{SILVER_TABLE}",
    "completion_timestamp": datetime.now().isoformat()
}

# Save results
dbutils.fs.put(
    f"/mnt/{environment}/datalake/metadata/silver_results.json",
    json.dumps(results),
    overwrite=True
)

print("Silver layer processing completed successfully!")
print(f"Results: {json.dumps(results, indent=2)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Data Quality Report

# COMMAND ----------

# Generate comprehensive data quality report
print("=== SILVER LAYER DATA QUALITY REPORT ===")
print()

# Geographic distribution
geo_stats = spark.sql(f"""
    SELECT 
        country_code,
        COUNT(*) as transaction_count,
        AVG(amount) as avg_amount,
        SUM(CASE WHEN is_high_risk_country THEN 1 ELSE 0 END) as high_risk_count
    FROM {DATABASE}.{SILVER_TABLE}
    WHERE silver_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
    GROUP BY country_code
    ORDER BY transaction_count DESC
    LIMIT 10
""")

print("Top 10 Countries by Transaction Volume:")
geo_stats.show()

# Merchant category analysis
merchant_stats = spark.sql(f"""
    SELECT 
        merchant_category,
        merchant_risk_category,
        COUNT(*) as transaction_count,
        AVG(amount) as avg_amount,
        AVG(preliminary_risk_score) as avg_risk_score
    FROM {DATABASE}.{SILVER_TABLE}
    WHERE silver_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
    GROUP BY merchant_category, merchant_risk_category
    ORDER BY avg_risk_score DESC
    LIMIT 10
""")

print("Merchant Categories by Risk:")
merchant_stats.show()

# Temporal patterns
temporal_stats = spark.sql(f"""
    SELECT 
        transaction_hour,
        COUNT(*) as transaction_count,
        AVG(amount) as avg_amount,
        AVG(preliminary_risk_score) as avg_risk_score,
        SUM(CASE WHEN is_night_time THEN 1 ELSE 0 END) as night_transactions
    FROM {DATABASE}.{SILVER_TABLE}
    WHERE silver_processed_timestamp >= current_timestamp() - INTERVAL 1 HOUR
    GROUP BY transaction_hour
    ORDER BY transaction_hour
""")

print("Hourly Transaction Patterns:")
temporal_stats.show(24)