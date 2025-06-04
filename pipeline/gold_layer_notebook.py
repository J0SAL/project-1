# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer Processing
# MAGIC ## Credit Card Fraud Detection Pipeline
# MAGIC 
# MAGIC This notebook creates aggregated analytics and insights from Silver layer data for fraud detection and business intelligence.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and Configuration

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from delta.tables import *
import json
from datetime import datetime, timedelta
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# COMMAND ----------

# Get parameters from workflow
dbutils.widgets.text("processing_mode", "batch", "Processing Mode (batch/streaming)")
dbutils.widgets.text("environment", "production", "Environment")
dbutils.widgets.text("aggregation_window", "1 hour", "Aggregation Window")
dbutils.widgets.text("lookback_hours", "24", "Lookback Hours for Analysis")

processing_mode = dbutils.widgets.get("processing_mode")
environment = dbutils.widgets.get("environment")
aggregation_window = dbutils.widgets.get("aggregation_window")
lookback_hours = int(dbutils.widgets.get("lookback_hours"))

print(f"Processing Mode: {processing_mode}")
print(f"Environment: {environment}")
print(f"Aggregation Window: {aggregation_window}")
print(f"Lookback Hours: {lookback_hours}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load Configuration and Silver Results

# COMMAND ----------

# Load configuration
config_path = f"/mnt/{environment}/datalake/metadata/config.json"
config_json = dbutils.fs.head(config_path)
config = json.loads(config_json)

# Load silver layer results
silver_results_path = f"/mnt/{environment}/datalake/metadata/silver_results.json"
silver_results_json = dbutils.fs.head(silver_results_path)
silver_results = json.loads(silver_results_json)

# Extract configuration values
GOLD_PATH = config["gold_path"]
GOLD_CHECKPOINT = config["gold_checkpoint"]
DATABASE = config["database"]
SILVER_TABLE = config["silver_table"]
GOLD_TABLE = config["gold_table"]

print("Configuration loaded successfully")
print(f"Silver records available: {silver_results['silver_records_processed']}")
print(f"High risk transactions: {silver_results['high_risk_transactions']}")
print(f"Silver data quality score: {silver_results['data_quality_score']:.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold Layer Analytics Functions

# COMMAND ----------

def create_customer_transaction_patterns(df):
    """Create customer transaction patterns and velocity analysis"""
    
    logger.info("Creating customer transaction patterns...")
    
    # Customer transaction patterns with time windows
    customer_patterns = (
        df
        .withWatermark("transaction_timestamp", "2 hours")
        .groupBy(
            col("customer_id"),
            window(col("transaction_timestamp"), aggregation_window).alias("time_window")
        )
        .agg(
            # Basic transaction metrics
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            stddev("amount").alias("amount_stddev"),
            min("amount").alias("min_amount"),
            max("amount").alias("max_amount"),
            
            # Merchant diversity
            countDistinct("merchant_code").alias("unique_merchants"),
            countDistinct("merchant_category").alias("unique_merchant_categories"),
            collect_set("merchant_category").alias("merchant_categories"),
            
            # Geographic patterns
            countDistinct("country_code").alias("unique_countries"),
            collect_set("country_code").alias("countries"),
            sum(case().when(col("is_high_risk_country"), 1).otherwise(0)).alias("high_risk_country_transactions"),
            
            # Temporal patterns
            sum(case().when(col("is_night_time"), 1).otherwise(0)).alias("night_transactions"),
            sum(case().when(col("is_weekend"), 1).otherwise(0)).alias("weekend_transactions"),
            sum(case().when(col("is_business_hours"), 1).otherwise(0)).alias("business_hours_transactions"),
            
            # Channel analysis
            countDistinct("channel").alias("unique_channels"),
            collect_set("channel").alias("channels_used"),
            avg("channel_risk_score").alias("avg_channel_risk"),
            
            # Risk indicators
            avg("preliminary_risk_score").alias("avg_risk_score"),
            max("preliminary_risk_score").alias("max_risk_score"),
            sum(case().when(col("preliminary_risk_score") > 0.7, 1).otherwise(0)).alias("high_risk_transactions"),
            sum(case().when(col("preliminary_risk_score").between(0.3, 0.7), 1).otherwise(0)).alias("medium_risk_transactions"),
            
            # Amount patterns
            sum(case().when(col("amount_bucket") == "xlarge", 1).otherwise(0)).alias("xlarge_amount_transactions"),
            sum(case().when(col("amount_bucket") == "large", 1).otherwise(0)).alias("large_amount_transactions"),
            
            # Latest transaction info
            max("transaction_timestamp").alias("latest_transaction"),
            min("transaction_timestamp").alias("earliest_transaction")
        )
        .withColumns({
            # Calculate derived risk metrics
            "velocity_risk_score": case()
                .when(col("transaction_count") > 20, 1.0)
                .when(col("transaction_count") > 10, 0.7)
                .when(col("transaction_count") > 5, 0.3)
                .otherwise(0.0),
            
            "amount_risk_score": case()
                .when(col("total_amount") > 10000, 1.0)
                .when(col("total_amount") > 5000, 0.7)
                .when(col("avg_amount") > 1000, 0.5)
                .otherwise(0.0),
            
            "geographic_risk_score": case()
                .when(col("unique_countries") > 3, 1.0)
                .when(col("unique_countries") > 1, 0.6)
                .when(col("high_risk_country_transactions") > 0, 0.8)
                .otherwise(0.0),
            
            "temporal_risk_score": case()
                .when(col("night_transactions") > col("transaction_count") * 0.8, 0.9)
                .when(col("weekend_transactions") > col("transaction_count") * 0.9, 0.6)
                .otherwise(0.0),
            
            "merchant_diversity_risk": case()
                .when(col("unique_merchants") > 15, 0.8)
                .when(col("unique_merchants") > 10, 0.5)
                .otherwise(0.0),
            
            # Time window metadata
            "window_start": col("time_window.start"),
            "window_end": col("time_window.end"),
            "analysis_timestamp": current_timestamp(),
            "pattern_type": lit("customer_velocity")
        })
        .withColumn(
            # Overall risk score calculation
            "overall_risk_score",
            (col("velocity_risk_score") * 0.3 +
             col("amount_risk_score") * 0.25 +
             col("geographic_risk_score") * 0.2 +
             col("temporal_risk_score") * 0.15 +
             col("merchant_diversity_risk") * 0.1)
        )
        .withColumn(
            # Risk categorization
            "risk_category",
            case()
            .when(col("overall_risk_score") > 0.8, "CRITICAL")
            .when(col("overall_risk_score") > 0.6, "HIGH")
            .when(col("overall_risk_score") > 0.4, "MEDIUM")
            .when(col("overall_risk_score") > 0.2, "LOW")
            .otherwise("MINIMAL")
        )
        .drop("time_window")
    )
    
    logger.info("Customer transaction patterns created successfully")
    return customer_patterns

def create_merchant_risk_analysis(df):
    """Create merchant risk analysis and patterns"""
    
    logger.info("Creating merchant risk analysis...")
    
    merchant_analysis = (
        df
        .groupBy(
            col("merchant_code"),
            col("merchant_name_clean"),
            col("merchant_category"),
            window(col("transaction_timestamp"), aggregation_window).alias("time_window")
        )
        .agg(
            # Transaction volume metrics
            count("*").alias("transaction_count"),
            countDistinct("customer_id").alias("unique_customers"),
            sum("amount").alias("total_volume"),
            avg("amount").alias("avg_transaction_amount"),
            
            # Risk indicators
            avg("preliminary_risk_score").alias("avg_customer_risk"),
            sum(case().when(col("preliminary_risk_score") > 0.7, 1).otherwise(0)).alias("high_risk_customers"),
            
            # Geographic spread
            countDistinct("country_code").alias("countries_served"),
            sum(case().when(col("is_high_risk_country"), 1).otherwise(0)).alias("high_risk_country_transactions"),
            
            # Temporal patterns
            sum(case().when(col("is_night_time"), 1).otherwise(0)).alias("night_transactions"),
            countDistinct("transaction_hour").alias("operating_hours_span"),
            
            # Channel analysis
            countDistinct("channel").alias("channels_used"),
            
            # Amount patterns
            stddev("amount").alias("amount_volatility"),
            expr("percentile_approx(amount, 0.95)").alias("amount_95th_percentile")
        )
        .withColumns({
            # Calculate merchant risk indicators
            "customer_concentration_risk": case()
                .when(col("unique_customers") < 5, 0.9)
                .when(col("unique_customers") < 20, 0.6)
                .otherwise(0.2),
            
            "volume_risk": case()
                .when(col("avg_transaction_amount") > 5000, 0.8)
                .when(col("avg_transaction_amount") > 1000, 0.5)
                .otherwise(0.1),
            
            "geographic_risk": case()
                .when(col("high_risk_country_transactions") > col("transaction_count") * 0.5, 0.9)
                .when(col("high_risk_country_transactions") > 0, 0.6)
                .otherwise(0.1),
            
            "operational_risk": case()
                .when(col("night_transactions") > col("transaction_count") * 0.8, 0.7)
                .when(col("operating_hours_span") > 20, 0.5)
                .otherwise(0.1),
            
            # Time window metadata
            "window_start": col("time_window.start"),
            "window_end": col("time_window.end"),
            "analysis_timestamp": current_timestamp(),
            "pattern_type": lit("merchant_risk")
        })
        .withColumn(
            "merchant_risk_score",
            (col("customer_concentration_risk") * 0.3 +
             col("volume_risk") * 0.25 +
             col("geographic_risk") * 0.25 +
             col("operational_risk") * 0.2)
        )
        .withColumn(
            "merchant_risk_category",
            case()
            .when(col("merchant_risk_score") > 0.7, "HIGH_RISK")
            .when(col("merchant_risk_score") > 0.4, "MEDIUM_RISK")
            .otherwise("LOW_RISK")
        )
        .drop("time_window")
    )
    
    logger.info("Merchant risk analysis created successfully")
    return merchant_analysis

def create_geographic_fraud_patterns(df):
    """Create geographic fraud pattern analysis"""
    
    logger.info("Creating geographic fraud patterns...")
    
    geographic_patterns = (
        df
        .groupBy(
            col("country_code"),
            col("location_clean"),
            window(col("transaction_timestamp"), aggregation_window).alias("time_window")
        )
        .agg(
            # Volume metrics
            count("*").alias("transaction_count"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("merchant_code").alias("unique_merchants"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            
            # Risk metrics
            avg("preliminary_risk_score").alias("avg_risk_score"),
            sum(case().when(col("preliminary_risk_score") > 0.7, 1).otherwise(0)).alias("high_risk_count"),
            
            # Pattern indicators
            sum(case().when(col("is_night_time"), 1).otherwise(0)).alias("night_transactions"),
            countDistinct("channel").alias("channels_used"),
            
            # Velocity indicators
            max("transactions_last_hour").alias("max_customer_velocity")
        )
        .withColumns({
            # Geographic risk indicators
            "transaction_density": col("transaction_count") / (col("unique_customers") + 1),
            "merchant_diversity": col("unique_merchants") / (col("transaction_count") + 1),
            "risk_concentration": col("high_risk_count") / (col("transaction_count") + 1),
            
            # Time window metadata
            "window_start": col("time_window.start"),
            "window_end": col("time_window.end"),
            "analysis_timestamp": current_timestamp(),
            "pattern_type": lit("geographic_fraud")
        })
        .withColumn(
            "geographic_fraud_score",
            case()
            .when(col("risk_concentration") > 0.3, 0.9)
            .when(col("risk_concentration") > 0.1, 0.6)
            .when(col("transaction_density") > 10, 0.7)
            .when(col("max_customer_velocity") > 15, 0.8)
            .otherwise(0.2)
        )
        .drop("time_window")
    )
    
    logger.info("Geographic fraud patterns created successfully")
    return geographic_patterns

def create_temporal_fraud_analysis(df):
    """Create temporal fraud pattern analysis"""
    
    logger.info("Creating temporal fraud analysis...")
    
    temporal_analysis = (
        df
        .withColumn("hour_bucket", col("transaction_hour"))
        .withColumn("day_bucket", col("transaction_day"))
        .groupBy(
            col("hour_bucket"),
            col("day_bucket"),
            window(col("transaction_timestamp"), aggregation_window).alias("time_window")
        )
        .agg(
            count("*").alias("transaction_count"),
            countDistinct("customer_id").alias("unique_customers"),
            avg("amount").alias("avg_amount"),
            avg("preliminary_risk_score").alias("avg_risk_score"),
            sum(case().when(col("preliminary_risk_score") > 0.7, 1).otherwise(0)).alias("high_risk_count"),
            sum(case().when(col("is_high_risk_country"), 1).otherwise(0)).alias("high_risk_geo_count")
        )
        .withColumns({
            "risk_ratio": col("high_risk_count") / (col("transaction_count") + 1),
            "geo_risk_ratio": col("high_risk_geo_count") / (col("transaction_count") + 1),
            
            # Time classifications
            "time_period": case()
                .when(col("hour_bucket").between(6, 12), "morning")
                .when(col("hour_bucket").between(12, 18), "afternoon")
                .when(col("hour_bucket").between(18, 22), "evening")
                .otherwise("night"),
            
            "day_type": case()
                .when(col("day_bucket").isin([1, 7]), "weekend")
                .otherwise("weekday"),
            
            # Time window metadata
            "window_start": col("time_window.start"),
            "window_end": col("time_window.end"),
            "analysis_timestamp": current_timestamp(),
            "pattern_type": lit("temporal_fraud")
        })
        .withColumn(
            "temporal_risk_score",
            case()
            .when((col("time_period") == "night") & (col("risk_ratio") > 0.2), 0.9)
            .when((col("day_type") == "weekend") & (col("risk_ratio") > 0.15), 0.7)
            .when(col("risk_ratio") > 0.1, 0.6)
            .otherwise(0.2)
        )
        .drop("time_window")
    )
    
    logger.info("Temporal fraud analysis created successfully")
    return temporal_analysis

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold Layer Processing Function

# COMMAND ----------

def process_gold_batch(batch_df, batch_id):
    """Process gold layer batch and create comprehensive analytics"""
    logger.info(f"Processing gold batch {batch_id} with {batch_df.count()} records")
    
    start_time = datetime.now()
    
    try:
        # Create customer transaction patterns
        customer_patterns = create_customer_transaction_patterns(batch_df)
        
        # Create merchant risk analysis
        merchant_analysis = create_merchant_risk_analysis(batch_df)
        
        # Create geographic fraud patterns
        geographic_patterns = create_geographic_fraud_patterns(batch_df)
        
        # Create temporal fraud analysis
        temporal_analysis = create_temporal_fraud_analysis(batch_df)
        
        # Combine all patterns into main gold table
        all_patterns = (
            customer_patterns.select(
                col("customer_id").alias("entity_id"),
                col("pattern_type"),
                col("overall_risk_score").alias("risk_score"),
                col("risk_category"),
                col("transaction_count"),
                col("total_amount"),
                col("window_start"),
                col("window_end"),
                col("analysis_timestamp"),
                # Customer-specific columns
                col("unique_merchants"),
                col("unique_countries"),
                col("night_transactions"),
                col("weekend_transactions"),
                col("high_risk_transactions").alias("anomaly_count"),
                to_json(struct(
                    col("avg_amount"),
                    col("amount_stddev"),
                    col("velocity_risk_score"),
                    col("amount_risk_score"),
                    col("geographic_risk_score"),
                    col("temporal_risk_score"),
                    col("merchant_diversity_risk")
                )).alias("additional_metrics")
            )
            .union(
                merchant_analysis.select(
                    col("merchant_code").alias("entity_id"),
                    col("pattern_type"),
                    col("merchant_risk_score").alias("risk_score"),
                    col("merchant_risk_category").alias("risk_category"),
                    col("transaction_count"),
                    col("total_volume").alias("total_amount"),
                    col("window_start"),
                    col("window_end"),
                    col("analysis_timestamp"),
                    col("unique_customers").alias("unique_merchants"),
                    col("countries_served").alias("unique_countries"),
                    col("night_transactions"),
                    lit(0).alias("weekend_transactions"),
                    col("high_risk_customers").alias("anomaly_count"),
                    to_json(struct(
                        col("avg_transaction_amount"),
                        col("amount_volatility"),
                        col("customer_concentration_risk"),
                        col("volume_risk"),
                        col("geographic_risk"),
                        col("operational_risk")
                    )).alias("additional_metrics")
                )
            )
            .union(
                geographic_patterns.select(
                    concat(col("country_code"), lit("_"), col("location_clean")).alias("entity_id"),
                    col("pattern_type"),
                    col("geographic_fraud_score").alias("risk_score"),
                    lit("GEOGRAPHIC").alias("risk_category"),
                    col("transaction_count"),
                    col("total_amount"),
                    col("window_start"),
                    col("window_end"),
                    col("analysis_timestamp"),
                    col("unique_merchants"),
                    lit(1).alias("unique_countries"),
                    col("night_transactions"),
                    lit(0).alias("weekend_transactions"),
                    col("high_risk_count").alias("anomaly_count"),
                    to_json(struct(
                        col("avg_amount"),
                        col("transaction_density"),
                        col("merchant_diversity"),
                        col("risk_concentration"),
                        col("max_customer_velocity")
                    )).alias("additional_metrics")
                )
            )
            .union(
                temporal_analysis.select(
                    concat(lit("TIME_"), col("hour_bucket"), lit("_"), col("day_bucket")).alias("entity_id"),
                    col("pattern_type"),
                    col("temporal_risk_score").alias("risk_score"),
                    col("time_period").alias("risk_category"),
                    col("transaction_count"),
                    lit(0.0).alias("total_amount"),
                    col("window_start"),
                    col("window_end"),
                    col("analysis_timestamp"),
                    lit(0).alias("unique_merchants"),
                    lit(0).alias("unique_countries"),
                    lit(0).alias("night_transactions"),
                    lit(0).alias("weekend_transactions"),
                    col("high_risk_count").alias("anomaly_count"),
                    to_json(struct(
                        col("avg_amount"),
                        col("avg_risk_score"),
                        col("risk_ratio"),
                        col("geo_risk_ratio"),
                        col("day_type")
                    )).alias("additional_metrics")
                )
            )
        )
        
        # Write to Gold table
        all_patterns.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"{DATABASE}.{GOLD_TABLE}")
        
        # Trigger anomaly detection for high-risk patterns
        high_risk_patterns = all_patterns.filter(col("risk_score") > 0.6)
        if high_risk_patterns.count() > 0:
            trigger_anomaly_alerts(high_risk_patterns, batch_id)
        
        # Log success metrics
        end_time = datetime.now()
        processing_time = (end_time - start_time).total_seconds()
        
        metrics_data = [{
            "batch_id": str(batch_id),
            "task_name": "gold_layer",
            "record_count": all_patterns.count(),
            "processing_time_seconds": processing_time,
            "data_quality_score": 1.0,  # Gold layer assumed high quality
            "status": "success",
            "timestamp": end_time.isoformat(),
            "environment": environment,
            "high_risk_patterns": high_risk_patterns.count()
        }]
        
        spark.createDataFrame(metrics_data).write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(f"{DATABASE}.pipeline_metrics")
        
        logger.info(f"Gold batch {batch_id} processed successfully in {processing_time:.2f} seconds")
        
    except Exception as e:
        logger.error(f"Failed to process gold batch {batch_id}: {str(e)}")
        
        error_data = [{
            "batch_id": str(batch_id),
            "task_name": "gold_layer",
            "error_message": str(e),
            "error_timestamp": datetime.now().isoformat(),
            "environment": environment
        }]
        
        spark.createDataFrame(error_data).write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(f"{DATABASE}.pipeline_errors")
        
        raise

def trigger_anomaly_alerts(high_risk_df, batch_id):
    """Trigger alerts for high-risk patterns detected"""
    try:
        alerts = high_risk_df.select(
            col("entity_id"),
            col("pattern_type"),
            col("risk_score"),
            col("risk_category"),
            col("anomaly_count"),
            col("analysis_timestamp")
        ).collect()
        
        for alert in alerts:
            alert_message = {
                "alert_type": "fraud_pattern_detection",
                "batch_id": str(batch_id),
                "entity_id": alert["entity_id"],
                "pattern_type": alert["pattern_type"],
                "risk_score": float(alert["risk_score"]),
                "risk_category": alert["risk_category"],
                "anomaly_count": alert["anomaly_count"],
                "timestamp": alert["analysis_timestamp"].isoformat(),
                "environment": environment
            }
            
            # Log alert (in production, send to alerting system)
            logger.warning(f"HIGH RISK PATTERN ALERT: {json.dumps(alert_message)}")
            
        # Store alerts in dedicated table
        alerts_df = spark.createDataFrame([{
            "batch_id": str(batch_id),
            "alert_count": len(alerts),
            "alert_timestamp": datetime.now().isoformat(),
            "alert_details": json.dumps([dict(alert.asDict()) for alert in alerts])
        }])
        
        alerts_df.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(f"{DATABASE}.fraud_alerts")
            
    except Exception as e:
        logger.error(f"Failed to trigger anomaly alerts: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create Gold Tables

# COMMAND ----------

# Create main gold table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.{GOLD_TABLE} (
        entity_id STRING,
        pattern_type STRING,
        risk_score DOUBLE,
        risk_category STRING,
        transaction_count BIGINT,
        total_amount DECIMAL(15,2),
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        analysis_timestamp TIMESTAMP,
        unique_merchants BIGINT,
        unique_countries BIGINT,
        night_transactions BIGINT,
        weekend_transactions BIGINT,
        anomaly_count BIGINT,
        additional_metrics STRING
    ) USING DELTA
    LOCATION '{GOLD_PATH}'
    PARTITIONED BY (pattern_type)
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true'
    )
""")

# Create fraud alerts table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.fraud_alerts (
        batch_id STRING,
        alert_count BIGINT,
        alert_timestamp STRING,
        alert_details STRING
    ) USING DELTA
    PARTITIONED BY (date(alert_timestamp))
""")

print("Gold layer tables created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Start Gold Layer Processing

# COMMAND ----------

if processing_mode == "streaming":
    # Streaming mode
    logger.info("Starting streaming gold layer processing...")
    
    gold_df = (
        spark.readStream
        .format("delta")
        .table(f"{DATABASE}.{SILVER_TABLE}")
        .filter(col("silver_processed_timestamp") >= lit(silver_results["completion_timestamp"]))
    )
    
    # Start streaming query
    gold_query = (
        gold_df.writeStream
        .outputMode("append")
        .option("checkpointLocation", GOLD_CHECKPOINT)
        .trigger(processingTime="300 seconds")  # 5-minute intervals
        .foreachBatch(process_gold_batch)
        .queryName("gold_layer_streaming")
        .start()
    )
    
    # Run for limited time in workflow
    import time
    time.sleep(600)  # Run for 10 minutes
    gold_query.stop()
    
    logger.info("Gold layer streaming completed")

else:
    # Batch mode
    logger.info("Starting batch gold layer processing...")
    
    # Read data from silver layer (last N hours)
    cutoff_time = datetime.now() - timedelta(hours=lookback_hours)
    
    gold_df = spark.sql(f"""
        SELECT * FROM {DATABASE}.{SILVER_TABLE}
        WHERE silver_processed_timestamp >= '{cutoff_time.isoformat()}'
        AND preliminary_risk_score IS NOT NULL
    """)
    
    if gold_df.count() > 0:
        process_gold_batch(gold_df, "gold_batch_001")
        logger.info("Gold layer batch processing completed")
    else:
        logger.info("No data to process for gold layer")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Create Analytics Views

# COMMAND ----------

# Create comprehensive analytics views for dashboards

# Real-time fraud risk dashboard
spark.sql(f"""
    CREATE OR REPLACE VIEW {DATABASE}.fraud_risk_dashboard AS
    SELECT 
        pattern_type,
        risk_category,
        COUNT(*) as pattern_count,
        AVG(risk_score) as avg_risk_score,
        SUM(transaction_count) as total_transactions,
        SUM(total_amount) as total_amount,
        SUM(anomaly_count) as total_anomalies,
        MAX(analysis_timestamp) as latest_analysis
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
    GROUP BY pattern_type, risk_category
    ORDER BY avg_risk_score DESC, total_anomalies DESC
""")

# Customer risk profiles
spark.sql(f"""
    CREATE OR REPLACE VIEW {DATABASE}.customer_risk_profiles AS
    SELECT 
        entity_id as customer_id,
        MAX(risk_score) as max_risk_score,
        AVG(risk_score) as avg_risk_score,
        COUNT(*) as analysis_periods,
        SUM(transaction_count) as total_transactions,
        SUM(total_amount) as total_amount,
        SUM(anomaly_count) as total_anomalies,
        MAX(analysis_timestamp) as last_analysis,
        CASE 
            WHEN MAX(risk_score) > 0.8 THEN 'CRITICAL'
            WHEN MAX(risk_score) > 0.6 THEN 'HIGH' 
            WHEN MAX(risk_score) > 0.4 THEN 'MEDIUM'
            ELSE 'LOW'
        END as risk_tier
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE pattern_type = 'customer_velocity'
    AND analysis_timestamp >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY entity_id
    ORDER BY max_fraud_score DESC
""")

# Temporal fraud patterns
spark.sql(f"""
    CREATE OR REPLACE VIEW {DATABASE}.temporal_fraud_patterns AS
    SELECT 
        EXTRACT(HOUR FROM window_start) as hour_of_day,
        EXTRACT(DOW FROM window_start) as day_of_week,
        CASE 
            WHEN EXTRACT(DOW FROM window_start) IN (1, 7) THEN 'Weekend'
            ELSE 'Weekday'
        END as day_type,
        CASE 
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 6 AND 12 THEN 'Morning'
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 12 AND 18 THEN 'Afternoon'
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 18 AND 22 THEN 'Evening'
            ELSE 'Night'
        END as time_period,
        AVG(risk_score) as avg_fraud_risk,
        SUM(transaction_count) as total_transactions,
        SUM(anomaly_count) as total_anomalies,
        COUNT(*) as analysis_periods
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE pattern_type = 'temporal_fraud'
    AND analysis_timestamp >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY 
        EXTRACT(HOUR FROM window_start),
        EXTRACT(DOW FROM window_start),
        CASE WHEN EXTRACT(DOW FROM window_start) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END,
        CASE 
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 6 AND 12 THEN 'Morning'
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 12 AND 18 THEN 'Afternoon'
            WHEN EXTRACT(HOUR FROM window_start) BETWEEN 18 AND 22 THEN 'Evening'
            ELSE 'Night'
        END
    ORDER BY avg_fraud_risk DESC
""")

print("Analytics views created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validation and Health Check

# COMMAND ----------

# Check gold layer data
gold_count = spark.sql(f"""
    SELECT COUNT(*) as record_count 
    FROM {DATABASE}.{GOLD_TABLE} 
    WHERE analysis_timestamp >= current_timestamp() - INTERVAL 1 HOUR
""").collect()[0][0]

print(f"Patterns analyzed in gold layer (last hour): {gold_count}")

# Risk distribution analysis
risk_distribution = spark.sql(f"""
    SELECT 
        pattern_type,
        risk_category,
        COUNT(*) as pattern_count,
        AVG(risk_score) as avg_risk_score,
        SUM(anomaly_count) as total_anomalies
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
    GROUP BY pattern_type, risk_category
    ORDER BY pattern_type, avg_risk_score DESC
""")

print("Risk Distribution by Pattern Type:")
risk_distribution.show(50, truncate=False)

# High-risk alerts summary
alert_summary = spark.sql(f"""
    SELECT 
        COUNT(*) as total_alerts,
        SUM(alert_count) as total_alert_instances,
        MAX(alert_timestamp) as latest_alert
    FROM {DATABASE}.fraud_alerts
    WHERE alert_timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0]

print(f"Fraud Alerts (Last 24 Hours):")
print(f"  Total Alert Batches: {alert_summary[0]}")
print(f"  Total Alert Instances: {alert_summary[1]}")
print(f"  Latest Alert: {alert_summary[2]}")

# Processing performance metrics
performance_metrics = spark.sql(f"""
    SELECT 
        AVG(processing_time_seconds) as avg_processing_time,
        COUNT(*) as batch_count,
        SUM(record_count) as total_patterns,
        AVG(data_quality_score) as avg_quality_score
    FROM {DATABASE}.pipeline_metrics 
    WHERE task_name = 'gold_layer' 
    AND timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0]

print(f"Processing Performance (Last 24 Hours):")
print(f"  Average Processing Time: {performance_metrics[0]:.2f} seconds")
print(f"  Batches Processed: {performance_metrics[1]}")
print(f"  Total Patterns Generated: {performance_metrics[2]}")
print(f"  Average Quality Score: {performance_metrics[3]:.3f}")

# Check for processing errors
error_count = spark.sql(f"""
    SELECT COUNT(*) as error_count 
    FROM {DATABASE}.pipeline_errors 
    WHERE task_name = 'gold_layer' 
    AND error_timestamp >= date_sub(current_timestamp(), 1)
""").collect()[0][0]

if error_count > 0:
    print(f"⚠️  {error_count} errors found in the last 24 hours")
    # Show recent errors
    spark.sql(f"""
        SELECT error_message, error_timestamp 
        FROM {DATABASE}.pipeline_errors 
        WHERE task_name = 'gold_layer' 
        AND error_timestamp >= date_sub(current_timestamp(), 1)
        ORDER BY error_timestamp DESC
        LIMIT 5
    """).show(truncate=False)
else:
    print("✅ No errors found in the last 24 hours")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Generate Business Intelligence Summary

# COMMAND ----------

# Generate comprehensive business intelligence summary
print("=== GOLD LAYER BUSINESS INTELLIGENCE SUMMARY ===")
print()

# Top risk customers
print("🚨 TOP 10 HIGH-RISK CUSTOMERS:")
spark.sql(f"""
    SELECT 
        customer_id,
        max_risk_score,
        total_transactions,
        total_amount,
        total_anomalies,
        risk_tier
    FROM {DATABASE}.customer_risk_profiles
    ORDER BY max_risk_score DESC
    LIMIT 10
""").show()

# Merchant risk insights
print("🏪 TOP 10 RISKY MERCHANTS:")
spark.sql(f"""
    SELECT 
        merchant_code,
        max_risk_score,
        total_transactions,
        total_volume,
        active_days
    FROM {DATABASE}.merchant_risk_analysis
    ORDER BY max_risk_score DESC
    LIMIT 10
""").show()

# Geographic fraud hotspots
print("🌍 GEOGRAPHIC FRAUD HOTSPOTS:")
spark.sql(f"""
    SELECT 
        location_identifier,
        fraud_risk_level,
        max_fraud_score,
        total_transactions,
        total_anomalies
    FROM {DATABASE}.geographic_fraud_hotspots
    WHERE fraud_risk_level IN ('HIGH_RISK', 'MEDIUM_RISK')
    ORDER BY max_fraud_score DESC
    LIMIT 15
""").show()

# Time-based fraud patterns
print("⏰ HIGH-RISK TIME PERIODS:")
spark.sql(f"""
    SELECT 
        time_period,
        day_type,
        hour_of_day,
        avg_fraud_risk,
        total_transactions,
        total_anomalies
    FROM {DATABASE}.temporal_fraud_patterns
    WHERE avg_fraud_risk > 0.5
    ORDER BY avg_fraud_risk DESC
    LIMIT 10
""").show()

# Overall fraud statistics
fraud_stats = spark.sql(f"""
    SELECT 
        SUM(CASE WHEN risk_score > 0.8 THEN 1 ELSE 0 END) as critical_patterns,
        SUM(CASE WHEN risk_score BETWEEN 0.6 AND 0.8 THEN 1 ELSE 0 END) as high_risk_patterns,
        SUM(CASE WHEN risk_score BETWEEN 0.4 AND 0.6 THEN 1 ELSE 0 END) as medium_risk_patterns,
        SUM(CASE WHEN risk_score < 0.4 THEN 1 ELSE 0 END) as low_risk_patterns,
        COUNT(*) as total_patterns,
        AVG(risk_score) as overall_avg_risk_score
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
""").collect()[0]

print("📊 OVERALL FRAUD RISK STATISTICS (Last 24 Hours):")
print(f"  Critical Risk Patterns (>0.8): {fraud_stats[0]}")
print(f"  High Risk Patterns (0.6-0.8): {fraud_stats[1]}")
print(f"  Medium Risk Patterns (0.4-0.6): {fraud_stats[2]}")
print(f"  Low Risk Patterns (<0.4): {fraud_stats[3]}")
print(f"  Total Patterns Analyzed: {fraud_stats[4]}")
print(f"  Overall Average Risk Score: {fraud_stats[5]:.3f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Output Results for Anomaly Detection

# COMMAND ----------

# Store results for anomaly detection task
results = {
    "gold_patterns_generated": gold_count,
    "critical_risk_patterns": fraud_stats[0],
    "high_risk_patterns": fraud_stats[1],
    "overall_risk_score": float(fraud_stats[5]) if fraud_stats[5] else 0.0,
    "alert_count": alert_summary[1] if alert_summary[1] else 0,
    "processing_status": "success" if error_count == 0 else "with_errors",
    "gold_table": f"{DATABASE}.{GOLD_TABLE}",
    "completion_timestamp": datetime.now().isoformat(),
    "analytics_views": [
        f"{DATABASE}.fraud_risk_dashboard",
        f"{DATABASE}.customer_risk_profiles",
        f"{DATABASE}.merchant_risk_analysis",
        f"{DATABASE}.geographic_fraud_hotspots",
        f"{DATABASE}.temporal_fraud_patterns"
    ]
}

# Save results
dbutils.fs.put(
    f"/mnt/{environment}/datalake/metadata/gold_results.json",
    json.dumps(results),
    overwrite=True
)

print("Gold layer processing completed successfully!")
print(f"Results: {json.dumps(results, indent=2)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Performance Optimization

# COMMAND ----------

# Optimize Delta tables for better query performance
def optimize_gold_tables():
    """Optimize gold layer tables for better performance"""
    
    logger.info("Starting gold layer table optimization...")
    
    try:
        # Optimize main gold table
        spark.sql(f"OPTIMIZE {DATABASE}.{GOLD_TABLE} ZORDER BY (pattern_type, risk_score)")
        logger.info(f"Optimized {DATABASE}.{GOLD_TABLE}")
        
        # Optimize fraud alerts table
        spark.sql(f"OPTIMIZE {DATABASE}.fraud_alerts")
        logger.info(f"Optimized {DATABASE}.fraud_alerts")
        
        # Update table statistics
        spark.sql(f"ANALYZE TABLE {DATABASE}.{GOLD_TABLE} COMPUTE STATISTICS")
        spark.sql(f"ANALYZE TABLE {DATABASE}.fraud_alerts COMPUTE STATISTICS")
        
        # Vacuum old files (retain 7 days)
        spark.sql(f"VACUUM {DATABASE}.{GOLD_TABLE} RETAIN 168 HOURS")
        spark.sql(f"VACUUM {DATABASE}.fraud_alerts RETAIN 168 HOURS")
        
        logger.info("Gold layer optimization completed successfully")
        
    except Exception as e:
        logger.warning(f"Table optimization failed: {str(e)}")

# Run optimization
optimize_gold_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Data Quality Monitoring

# COMMAND ----------

# Create data quality monitoring for gold layer
def monitor_gold_data_quality():
    """Monitor data quality in gold layer"""
    
    # Check for data freshness
    freshness_check = spark.sql(f"""
        SELECT 
            pattern_type,
            MAX(analysis_timestamp) as latest_analysis,
            COUNT(*) as pattern_count,
            current_timestamp() - MAX(analysis_timestamp) as data_age_minutes
        FROM {DATABASE}.{GOLD_TABLE}
        GROUP BY pattern_type
    """)
    
    print("Data Freshness Check:")
    freshness_check.show()
    
    # Check for anomalous risk score distributions
    risk_distribution_check = spark.sql(f"""
        SELECT 
            pattern_type,
            MIN(risk_score) as min_risk,
            MAX(risk_score) as max_risk,
            AVG(risk_score) as avg_risk,
            STDDEV(risk_score) as stddev_risk,
            COUNT(CASE WHEN risk_score > 1.0 THEN 1 END) as invalid_scores
        FROM {DATABASE}.{GOLD_TABLE}
        WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
        GROUP BY pattern_type
    """)
    
    print("Risk Score Distribution Check:")
    risk_distribution_check.show()
    
    # Check for missing or null critical fields
    null_check = spark.sql(f"""
        SELECT 
            'entity_id' as field_name,
            COUNT(*) - COUNT(entity_id) as null_count,
            COUNT(*) as total_count
        FROM {DATABASE}.{GOLD_TABLE}
        WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
        
        UNION ALL
        
        SELECT 
            'risk_score' as field_name,
            COUNT(*) - COUNT(risk_score) as null_count,
            COUNT(*) as total_count
        FROM {DATABASE}.{GOLD_TABLE}
        WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
        
        UNION ALL
        
        SELECT 
            'pattern_type' as field_name,
            COUNT(*) - COUNT(pattern_type) as null_count,
            COUNT(*) as total_count
        FROM {DATABASE}.{GOLD_TABLE}
        WHERE analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
    """)
    
    print("Null Value Check:")
    null_check.show()

# Run data quality monitoring
monitor_gold_data_quality()

# COMMAND ----------

# Final success message
print("🎉 Gold Layer Processing Completed Successfully!")
print(f"Generated {gold_count} fraud detection patterns")
print(f"Identified {fraud_stats[0]} critical risk patterns")
print(f"Created {len(results['analytics_views'])} analytics views for dashboards")
print("Ready for anomaly detection and alerting!")
HAVING MAX(risk_score) > 0.3
    ORDER BY max_risk_score DESC
""")

# Merchant risk analysis
spark.sql(f"""
    CREATE OR REPLACE VIEW {DATABASE}.merchant_risk_analysis AS
    SELECT 
        entity_id as merchant_code,
        MAX(risk_score) as max_risk_score,
        AVG(risk_score) as avg_risk_score,
        SUM(transaction_count) as total_transactions,
        SUM(total_amount) as total_volume,
        COUNT(DISTINCT date(analysis_timestamp)) as active_days,
        MAX(analysis_timestamp) as last_analysis
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE pattern_type = 'merchant_risk'
    AND analysis_timestamp >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY entity_id
    ORDER BY max_risk_score DESC, total_volume DESC
""")

# Geographic fraud hotspots
spark.sql(f"""
    CREATE OR REPLACE VIEW {DATABASE}.geographic_fraud_hotspots AS
    SELECT 
        entity_id as location_identifier,
        MAX(risk_score) as max_fraud_score,
        AVG(risk_score) as avg_fraud_score,
        SUM(transaction_count) as total_transactions,
        SUM(anomaly_count) as total_anomalies,
        MAX(analysis_timestamp) as last_analysis,
        CASE 
            WHEN MAX(risk_score) > 0.7 THEN 'HIGH_RISK'
            WHEN MAX(risk_score) > 0.4 THEN 'MEDIUM_RISK'
            ELSE 'LOW_RISK'
        END as fraud_risk_level
    FROM {DATABASE}.{GOLD_TABLE}
    WHERE pattern_type = 'geographic_fraud'
    AND analysis_timestamp >= current_timestamp() - INTERVAL 24 HOURS
    GROUP BY entity_id
    