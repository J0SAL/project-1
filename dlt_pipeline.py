# Databricks Delta Live Tables Pipeline
# Credit Card Transaction Processing with Medallion Architecture

import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# =============================================================================
# BRONZE LAYER - Raw Data Ingestion
# =============================================================================

@dlt.table(
    name="bronze_transactions",
    comment="Raw credit card transaction data ingested from Azure Blob Storage using Autoloader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def bronze_transactions():
    """
    Ingest raw transaction data from Azure Blob Storage using Autoloader.
    This table contains all raw data with minimal transformations.
    """
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/tmp/schema/credit_card_transactions")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.maxFilesPerTrigger", 1000)
        .load("abfss://credit-card-data@<storage_account_name>.dfs.core.windows.net/raw-data/")
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
        .withColumn("ingestion_date", current_date())
    )

# =============================================================================
# SILVER LAYER - Cleaned and Enriched Data
# =============================================================================

@dlt.table(
    name="silver_transactions",
    comment="Cleaned and enriched credit card transactions with data quality checks and feature engineering",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dlt.expect_or_fail("valid_transaction_id", "transaction_id IS NOT NULL")
@dlt.expect_or_fail("valid_amount", "amount > 0 AND amount < 10000")
@dlt.expect_or_fail("valid_currency", "currency = 'USD'")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL AND customer_id != ''")
@dlt.expect_or_drop("valid_merchant", "merchant_name IS NOT NULL AND merchant_category IS NOT NULL")
def silver_transactions():
    """
    Clean and enrich transaction data with additional features for analysis.
    Includes data quality checks and feature engineering.
    """
    return (
        dlt.read_stream("bronze_transactions")
        .filter(col("amount").isNotNull() & (col("amount") > 0))
        .withColumn("transaction_datetime", 
                   to_timestamp(concat(col("transaction_date"), lit(" "), col("transaction_time"))))
        .withColumn("hour_of_day", hour(col("transaction_datetime")))
        .withColumn("day_of_week", dayofweek(col("transaction_datetime")))
        .withColumn("month", month(col("transaction_datetime")))
        .withColumn("year", year(col("transaction_datetime")))
        .withColumn("quarter", quarter(col("transaction_datetime")))
        
        # Risk indicators
        .withColumn("is_high_amount", when(col("amount") > 500, 1).otherwise(0))
        .withColumn("is_unusual_hour", 
                   when((col("hour_of_day") < 6) | (col("hour_of_day") > 23), 1).otherwise(0))
        .withColumn("is_weekend_transaction", col("is_weekend"))
        
        # Amount categorization
        .withColumn("amount_category",
                   when(col("amount") < 20, "Low")
                   .when((col("amount") >= 20) & (col("amount") < 100), "Medium")
                   .when((col("amount") >= 100) & (col("amount") < 500), "High")
                   .otherwise("Very High"))
        
        # Time-based features
        .withColumn("is_business_hours", 
                   when((col("hour_of_day") >= 9) & (col("hour_of_day") <= 17) & (col("is_weekend") == 0), 1).otherwise(0))
        .withColumn("time_of_day_category",
                   when((col("hour_of_day") >= 6) & (col("hour_of_day") < 12), "Morning")
                   .when((col("hour_of_day") >= 12) & (col("hour_of_day") < 18), "Afternoon")
                   .when((col("hour_of_day") >= 18) & (col("hour_of_day") < 24), "Evening")
                   .otherwise("Night"))
        
        # Additional features for anomaly detection
        .withColumn("merchant_risk_score", 
                   when(col("merchant_category") == "Online Retail", 0.3)
                   .when(col("merchant_category") == "Gas Station", 0.1)
                   .when(col("merchant_category") == "Restaurant", 0.2)
                   .otherwise(0.25))
    )

@dlt.table(
    name="silver_customer_profiles",
    comment="Customer transaction profiles and behavior patterns for personalized analysis",
    table_properties={
        "quality": "silver"
    }
)
def silver_customer_profiles():
    """
    Create customer profiles based on transaction history.
    Used for personalized anomaly detection and customer segmentation.
    """
    return (
        dlt.read_stream("silver_transactions")
        .groupBy("customer_id", "customer_age", "customer_location")
        .agg(
            count("*").alias("total_transactions"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_transaction_amount"),
            stddev("amount").alias("stddev_amount"),
            max("amount").alias("max_transaction_amount"),
            min("amount").alias("min_transaction_amount"),
            sum("is_fraud").alias("fraud_count"),
            sum("is_high_amount").alias("high_amount_count"),
            sum("is_unusual_hour").alias("unusual_hour_count"),
            countDistinct("merchant_category").alias("unique_categories_used"),
            countDistinct("merchant_name").alias("unique_merchants_used"),
            countDistinct("transaction_date").alias("active_days"),
            avg("merchant_risk_score").alias("avg_merchant_risk")
        )
        .withColumn("avg_daily_transactions", 
                   col("total_transactions") / greatest(col("active_days"), lit(1)))
        .withColumn("fraud_rate", 
                   col("fraud_count") / greatest(col("total_transactions"), lit(1)))
        .withColumn("high_amount_rate",
                   col("high_amount_count") / greatest(col("total_transactions"), lit(1)))
        .withColumn("unusual_hour_rate",
                   col("unusual_hour_count") / greatest(col("total_transactions"), lit(1)))
        .withColumn("customer_risk_score",
                   (col("fraud_rate") * 0.4 + col("high_amount_rate") * 0.3 + 
                    col("unusual_hour_rate") * 0.2 + col("avg_merchant_risk") * 0.1))
    )

# =============================================================================
# GOLD LAYER - Aggregated Data for Analytics
# =============================================================================

@dlt.table(
    name="gold_daily_aggregates",
    comment="Daily transaction aggregates by merchant category for trend analysis and dashboards",
    table_properties={
        "quality": "gold"
    }
)
def gold_daily_aggregates():
    """
    Daily aggregated metrics by merchant category for trend analysis.
    Primary table for daily dashboard visualizations.
    """
    return (
        dlt.read_stream("silver_transactions")
        .groupBy("transaction_date", "merchant_category", "payment_method")
        .agg(
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            stddev("amount").alias("stddev_amount"),
            sum("is_fraud").alias("fraud_count"),
            sum("is_high_amount").alias("high_amount_count"),
            sum("is_unusual_hour").alias("unusual_hour_count"),
            sum("is_weekend_transaction").alias("weekend_transaction_count"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("merchant_name").alias("unique_merchants"),
            max("amount").alias("max_amount"),
            min("amount").alias("min_amount")
        )
        .withColumn("fraud_rate", col("fraud_count") / greatest(col("transaction_count"), lit(1)))
        .withColumn("high_amount_rate", col("high_amount_count") / greatest(col("transaction_count"), lit(1)))
        .withColumn("avg_amount_per_customer", col("total_amount") / greatest(col("unique_customers"), lit(1)))
        .withColumn("weekend_transaction_rate", col("weekend_transaction_count") / greatest(col("transaction_count"), lit(1)))
    )

@dlt.table(
    name="gold_hourly_patterns",
    comment="Hourly transaction patterns for identifying behavioral anomalies",
    table_properties={
        "quality": "gold"
    }
)
def gold_hourly_patterns():
    """
    Hourly transaction patterns to identify normal vs. abnormal transaction times.
    Used for time-based anomaly detection.
    """
    return (
        dlt.read_stream("silver_transactions")
        .groupBy("hour_of_day", "is_weekend", "merchant_category")
        .agg(
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            sum("is_fraud").alias("fraud_count"),
            countDistinct("customer_id").alias("unique_customers")
        )
        .withColumn("fraud_rate", col("fraud_count") / greatest(col("transaction_count"), lit(1)))
        .withColumn("transactions_per_customer", col("transaction_count") / greatest(col("unique_customers"), lit(1)))
    )

@dlt.table(
    name="gold_merchant_analysis",
    comment="Comprehensive merchant category performance and risk analysis",
    table_properties={
        "quality": "gold"
    }
)
def gold_merchant_analysis():
    """
    Merchant category analysis for business insights and risk assessment.
    """
    return (
        dlt.read_stream("silver_transactions")
        .groupBy("merchant_category", "payment_method", "customer_location")
        .agg(
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            stddev("amount").alias("amount_stddev"),
            sum("is_fraud").alias("fraud_count"),
            sum("is_high_amount").alias("high_amount_count"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("merchant_name").alias("unique_merchants"),
            countDistinct("transaction_date").alias("active_days"),
            avg("merchant_risk_score").alias("avg_risk_score")
        )
        .withColumn("fraud_rate", col("fraud_count") / greatest(col("transaction_count"), lit(1)))
        .withColumn("revenue_per_customer", col("total_amount") / greatest(col("unique_customers"), lit(1)))
        .withColumn("avg_daily_transactions", col("transaction_count") / greatest(col("active_days"), lit(1)))
        .withColumn("merchant_diversity", col("unique_merchants") / greatest(col("transaction_count"), lit(1)) * 100)
    )

@dlt.table(
    name="gold_anomaly_detection",
    comment="Statistical anomaly detection results using Z-scores and behavioral analysis",
    table_properties={
        "quality": "gold"
    }
)
def gold_anomaly_detection():
    """
    Advanced anomaly detection using statistical methods and customer behavior analysis.
    Identifies potentially fraudulent transactions based on multiple factors.
    """
    
    # Read silver layer data
    transactions = dlt.read_stream("silver_transactions")
    
    # Calculate customer daily statistics
    daily_customer_stats = (
        transactions
        .groupBy("customer_id", "transaction_date")
        .agg(
            count("*").alias("daily_transaction_count"),
            sum("amount").alias("daily_total_amount"),
            avg("amount").alias("daily_avg_amount"),
            sum("is_unusual_hour").alias("daily_unusual_hours"),
            countDistinct("merchant_category").alias("daily_unique_categories")
        )
    )
    
    # Calculate customer baseline statistics (historical averages)
    customer_baselines = (
        daily_customer_stats
        .groupBy("customer_id")
        .agg(
            avg("daily_transaction_count").alias("baseline_daily_transactions"),
            stddev("daily_transaction_count").alias("stddev_daily_transactions"),
            avg("daily_total_amount").alias("baseline_daily_amount"),
            stddev("daily_total_amount").alias("stddev_daily_amount"),
            avg("daily_avg_amount").alias("baseline_avg_amount"),
            stddev("daily_avg_amount").alias("stddev_avg_amount"),
            avg("daily_unusual_hours").alias("baseline_unusual_hours")
        )
    )
    
    # Join and calculate anomaly scores
    anomaly_scores = (
        daily_customer_stats
        .join(customer_baselines, "customer_id")
        .withColumn("transaction_count_zscore",
                   (col("daily_transaction_count") - col("baseline_daily_transactions")) / 
                   greatest(coalesce(col("stddev_daily_transactions"), lit(1)), lit(0.1)))
        .withColumn("amount_zscore",
                   (col("daily_total_amount") - col("baseline_daily_amount")) / 
                   greatest(coalesce(col("stddev_daily_amount"), lit(1)), lit(0.1)))
        .withColumn("avg_amount_zscore",
                   (col("daily_avg_amount") - col("baseline_avg_amount")) / 
                   greatest(coalesce(col("stddev_avg_amount"), lit(1)), lit(0.1)))
        
        # Calculate composite anomaly score
        .withColumn("anomaly_score",
                   (abs(col("transaction_count_zscore")) * 0.3 +
                    abs(col("amount_zscore")) * 0.4 +
                    abs(col("avg_amount_zscore")) * 0.3))
        
        # Classify anomalies
        .withColumn("anomaly_level",
                   when(col("anomaly_score") > 3, "High")
                   .when(col("anomaly_score") > 2, "Medium")
                   .when(col("anomaly_score") > 1.5, "Low")
                   .otherwise("Normal"))
        
        .withColumn("is_anomaly", when(col("anomaly_score") > 1.5, 1).otherwise(0))
    )
    
    return anomaly_scores.filter(col("is_anomaly") == 1)

@dlt.table(
    name="gold_fraud_detection_features",
    comment="Advanced fraud detection features using machine learning techniques",
    table_properties={
        "quality": "gold"
    }
)
def gold_fraud_detection_features():
    """
    Generate advanced features for fraud detection models.
    Includes velocity checks, spending patterns, and behavioral indicators.
    """
    
    transactions = dlt.read_stream("silver_transactions")
    
    # Define window specifications for various time-based calculations
    customer_window_1h = Window.partitionBy("customer_id").orderBy("transaction_datetime").rangeBetween(-3600, 0)
    customer_window_1d = Window.partitionBy("customer_id").orderBy("transaction_datetime").rangeBetween(-86400, 0)
    customer_window_7d = Window.partitionBy("customer_id").orderBy("transaction_datetime").rangeBetween(-604800, 0)
    
    return (
        transactions
        .withColumn("unix_timestamp", unix_timestamp("transaction_datetime"))
        
        # Velocity features (transactions in last hour/day)
        .withColumn("transactions_last_1h", 
                   count("*").over(customer_window_1h) - 1)  # Subtract current transaction
        .withColumn("amount_last_1h", 
                   sum("amount").over(customer_window_1h) - col("amount"))
        .withColumn("transactions_last_1d", 
                   count("*").over(customer_window_1d) - 1)
        .withColumn("amount_last_1d", 
                   sum("amount").over(customer_window_1d) - col("amount"))
        .withColumn("transactions_last_7d", 
                   count("*").over(customer_window_7d) - 1)
        .withColumn("amount_last_7d", 
                   sum("amount").over(customer_window_7d) - col("amount"))
        
        # Time since last transaction
        .withColumn("time_since_last_transaction",
                   col("unix_timestamp") - lag("unix_timestamp").over(
                       Window.partitionBy("customer_id").orderBy("transaction_datetime")))
        
        # Merchant diversity in recent transactions
        .withColumn("unique_merchants_1d",
                   size(collect_set("merchant_name").over(customer_window_1d)))
        .withColumn("unique_categories_1d",
                   size(collect_set("merchant_category").over(customer_window_1d)))
        
        # Amount relative to recent spending
        .withColumn("amount_vs_avg_1d",
                   col("amount") / greatest(
                       avg("amount").over(customer_window_1d), lit(1)))
        
        # Risk flags
        .withColumn("high_velocity_flag",
                   when(col("transactions_last_1h") > 5, 1).otherwise(0))
        .withColumn("high_amount_velocity_flag",
                   when(col("amount_last_1h") > 1000, 1).otherwise(0))
        .withColumn("rapid_succession_flag",
                   when(col("time_since_last_transaction") < 60, 1).otherwise(0))  # Less than 1 minute
        
        # Select relevant columns for fraud detection
        .select(
            "transaction_id", "customer_id", "transaction_datetime", "amount", 
            "merchant_category", "is_fraud", "transactions_last_1h", "amount_last_1h",
            "transactions_last_1d", "amount_last_1d", "transactions_last_7d", "amount_last_7d",
            "time_since_last_transaction", "unique_merchants_1d", "unique_categories_1d",
            "amount_vs_avg_1d", "high_velocity_flag", "high_amount_velocity_flag", 
            "rapid_succession_flag", "is_unusual_hour", "is_high_amount"
        )
    )

# =============================================================================
# MONITORING AND DATA QUALITY METRICS
# =============================================================================

@dlt.table(
    name="gold_data_quality_metrics",
    comment="Data quality metrics and pipeline monitoring information",
    table_properties={
        "quality": "monitoring"
    }
)
def gold_data_quality_metrics():
    """
    Monitor data quality and pipeline health metrics.
    """
    bronze_data = dlt.read_stream("bronze_transactions")
    silver_data = dlt.read_stream("silver_transactions")
    
    bronze_metrics = (
        bronze_data
        .agg(
            count("*").alias("bronze_record_count"),
            countDistinct("customer_id").alias("bronze_unique_customers"),
            sum(when(col("amount").isNull(), 1).otherwise(0)).alias("bronze_null_amounts"),
            max("ingestion_timestamp").alias("latest_ingestion_time")
        )
        .withColumn("layer", lit("bronze"))
        .withColumn("metric_timestamp", current_timestamp())
    )
    
    silver_metrics = (
        silver_data
        .agg(
            count("*").alias("silver_record_count"),
            countDistinct("customer_id").alias("silver_unique_customers"),
            sum("is_fraud").alias("total_fraud_transactions"),
            avg("amount").alias("avg_transaction_amount")
        )
        .withColumn("layer", lit("silver"))
        .withColumn("metric_timestamp", current_timestamp())
    )
    
    return bronze_metrics.unionByName(silver_metrics, allowMissingColumns=True)