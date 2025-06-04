# Complete PySpark + Great Expectations Example
# Modern approach using Validator API with sample dataset

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context.types.base import DataContextConfig
from great_expectations.data_context import BaseDataContext
import pandas as pd
import json
import random
from datetime import datetime, timedelta
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("GreatExpectationsExample") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

# =============================================================================
# 1. CREATE SAMPLE DATASET
# =============================================================================

def create_sample_credit_card_data(num_records=1000):
    """
    Create sample credit card transaction data for testing
    """
    logger.info(f"Creating sample dataset with {num_records} records...")
    
    # Sample data generation
    transaction_types = ["PURCHASE", "REFUND", "WITHDRAWAL", "TRANSFER", "PAYMENT"]
    currencies = ["USD", "EUR", "GBP", "JPY", "CAD"]
    channels = ["ONLINE", "POS", "ATM", "MOBILE"]
    merchant_categories = ["GROCERY", "GAS_STATION", "RESTAURANT", "RETAIL", "HOTEL"]
    countries = ["US", "CA", "UK", "DE", "FR", "JP", "AU"]
    
    # Generate sample data
    sample_data = []
    base_date = datetime.now() - timedelta(days=30)
    
    for i in range(num_records):
        # Create realistic transaction data
        amount = round(random.uniform(5.0, 5000.0), 2)
        
        # Add some data quality issues intentionally for testing
        card_number = f"{random.randint(1000, 9999)}{random.randint(1000, 9999)}{random.randint(1000, 9999)}{random.randint(1000, 9999)}"
        
        # Add some null values and invalid data for testing
        merchant_code = f"MRC{random.randint(1000, 9999)}" if random.random() > 0.05 else None
        customer_id = f"CUST{random.randint(10000000, 99999999)}" if random.random() > 0.02 else None
        
        # Add some invalid amounts for testing
        if random.random() < 0.03:  # 3% invalid amounts
            amount = -amount if random.random() < 0.5 else 999999
        
        # Add some invalid card numbers for testing
        if random.random() < 0.05:  # 5% invalid card numbers
            card_number = card_number[:12]  # Truncated card number
        
        transaction_data = {
            "transaction_id": f"TXN{i:08d}",
            "card_number": card_number,
            "amount": amount,
            "merchant_code": merchant_code,
            "merchant_name": f"Merchant {random.randint(1, 100)}",
            "merchant_category": random.choice(merchant_categories),
            "transaction_timestamp": base_date + timedelta(
                days=random.randint(0, 29),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59)
            ),
            "customer_id": customer_id,
            "transaction_type": random.choice(transaction_types),
            "currency": random.choice(currencies),
            "channel": random.choice(channels),
            "country_code": random.choice(countries),
            "is_weekend": random.choice([True, False]),
            "risk_score": round(random.uniform(0.0, 1.0), 3)
        }
        sample_data.append(transaction_data)
    
    # Create Spark DataFrame
    schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("card_number", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("merchant_code", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("transaction_timestamp", TimestampType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("is_weekend", BooleanType(), True),
        StructField("risk_score", DoubleType(), True)
    ])
    
    df = spark.createDataFrame(sample_data, schema)
    
    logger.info(f"✅ Sample dataset created with {df.count()} records")
    logger.info(f"Schema: {df.schema}")
    
    # Show sample data
    print("📊 Sample Data Preview:")
    df.select("transaction_id", "amount", "merchant_code", "transaction_type", "risk_score").show(10)
    
    return df

# =============================================================================
# 2. GREAT EXPECTATIONS SETUP (MODERN APPROACH)
# =============================================================================

def setup_great_expectations_context():
    """
    Set up Great Expectations context for Spark DataFrames
    """
    logger.info("Setting up Great Expectations context...")
    
    # Create configuration for Great Expectations
    config = DataContextConfig(
        config_version=3.0,
        datasources={
            "spark_datasource": {
                "class_name": "Datasource",
                "execution_engine": {
                    "class_name": "SparkDFExecutionEngine",
                    "persist": False
                },
                "data_connectors": {
                    "runtime_data_connector": {
                        "class_name": "RuntimeDataConnector",
                        "batch_identifiers": ["default_identifier_name"]
                    }
                }
            }
        },
        stores={
            "expectations_store": {
                "class_name": "ExpectationsStore",
                "store_backend": {
                    "class_name": "InMemoryStoreBackend"
                }
            },
            "validations_store": {
                "class_name": "ValidationsStore",
                "store_backend": {
                    "class_name": "InMemoryStoreBackend"
                }
            },
            "evaluation_parameter_store": {
                "class_name": "EvaluationParameterStore",
                "store_backend": {
                    "class_name": "InMemoryStoreBackend"
                }
            }
        },
        expectations_store_name="expectations_store",
        validations_store_name="validations_store",
        evaluation_parameter_store_name="evaluation_parameter_store",
        data_docs_sites={}
    )
    
    # Create context
    context = BaseDataContext(project_config=config)
    
    logger.info("✅ Great Expectations context initialized")
    return context

def create_expectation_suite(context, suite_name="credit_card_validation_suite"):
    """
    Create expectation suite for credit card data validation
    """
    logger.info(f"Creating expectation suite: {suite_name}")
    
    try:
        # Try to get existing suite
        suite = context.get_expectation_suite(suite_name)
        logger.info(f"✅ Using existing expectation suite: {suite_name}")
    except:
        # Create new suite
        suite = context.create_expectation_suite(suite_name)
        logger.info(f"✅ Created new expectation suite: {suite_name}")
    
    return suite

# =============================================================================
# 3. CREATE GREAT EXPECTATIONS VALIDATOR FROM SPARK DATAFRAME
# =============================================================================

def create_ge_validator_from_spark_df(df, context, suite, asset_name="credit_card_transactions"):
    """
    Create Great Expectations Validator from Spark DataFrame
    This replaces the old SparkDFDataset approach
    """
    logger.info(f"Creating Great Expectations Validator from Spark DataFrame...")
    
    # Create Runtime Batch Request
    batch_request = RuntimeBatchRequest(
        datasource_name="spark_datasource",
        data_connector_name="runtime_data_connector",
        data_asset_name=asset_name,
        runtime_parameters={"batch_data": df},
        batch_identifiers={
            "default_identifier_name": f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        }
    )
    
    # Create Validator
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite=suite
    )
    
    logger.info(f"✅ Validator created for DataFrame with {df.count()} rows")
    return validator, batch_request

# =============================================================================
# 4. DEFINE COMPREHENSIVE EXPECTATIONS
# =============================================================================

def add_basic_data_quality_expectations(validator):
    """
    Add basic data quality expectations
    """
    logger.info("Adding basic data quality expectations...")
    
    # 1. Column existence expectations
    validator.expect_column_to_exist("transaction_id")
    validator.expect_column_to_exist("amount")
    validator.expect_column_to_exist("transaction_timestamp")
    validator.expect_column_to_exist("customer_id")
    
    # 2. Null value expectations
    validator.expect_column_values_to_not_be_null("transaction_id")
    validator.expect_column_values_to_not_be_null("transaction_timestamp")
    
    # Allow some nulls for customer_id and merchant_code (realistic scenario)
    validator.expect_column_values_to_not_be_null("customer_id", mostly=0.95)
    validator.expect_column_values_to_not_be_null("merchant_code", mostly=0.90)
    
    # 3. Uniqueness expectations
    validator.expect_column_values_to_be_unique("transaction_id")
    
    logger.info("✅ Basic data quality expectations added")

def add_business_rule_expectations(validator):
    """
    Add business rule expectations specific to credit card transactions
    """
    logger.info("Adding business rule expectations...")
    
    # 1. Amount validations
    validator.expect_column_values_to_be_between(
        "amount", 
        min_value=0.01, 
        max_value=50000.0,
        mostly=0.95  # Allow for some test data with invalid amounts
    )
    
    # 2. Card number format validation (16 digits)
    validator.expect_column_values_to_match_regex(
        "card_number",
        regex=r"^\d{16}$",
        mostly=0.90  # Allow for some invalid card numbers in test data
    )
    
    # 3. Transaction type validation
    validator.expect_column_values_to_be_in_set(
        "transaction_type",
        ["PURCHASE", "REFUND", "WITHDRAWAL", "TRANSFER", "PAYMENT"]
    )
    
    # 4. Currency code validation (3 characters)
    validator.expect_column_values_to_match_regex(
        "currency",
        regex=r"^[A-Z]{3}$"
    )
    
    # 5. Risk score validation (0.0 to 1.0)
    validator.expect_column_values_to_be_between(
        "risk_score",
        min_value=0.0,
        max_value=1.0
    )
    
    # 6. Customer ID format validation
    validator.expect_column_values_to_match_regex(
        "customer_id",
        regex=r"^CUST\d{8}$",
        mostly=0.95
    )
    
    # 7. Country code validation (2 characters)
    validator.expect_column_values_to_match_regex(
        "country_code",
        regex=r"^[A-Z]{2}$"
    )
    
    logger.info("✅ Business rule expectations added")

def add_statistical_expectations(validator):
    """
    Add statistical expectations for data profiling
    """
    logger.info("Adding statistical expectations...")
    
    # 1. Amount statistics
    validator.expect_column_mean_to_be_between("amount", min_value=10.0, max_value=2000.0)
    validator.expect_column_stdev_to_be_between("amount", min_value=50.0, max_value=2000.0)
    
    # 2. Risk score statistics
    validator.expect_column_mean_to_be_between("risk_score", min_value=0.3, max_value=0.7)
    
    # 3. Distinct value counts
    validator.expect_column_distinct_values_to_be_in_set(
        "channel",
        ["ONLINE", "POS", "ATM", "MOBILE"]
    )
    
    # 4. Data freshness (transactions should be recent)
    validator.expect_column_max_to_be_between(
        "transaction_timestamp",
        min_value=datetime.now() - timedelta(days=60),
        max_value=datetime.now() + timedelta(days=1)
    )
    
    logger.info("✅ Statistical expectations added")

# =============================================================================
# 5. RUN VALIDATION AND ANALYZE RESULTS
# =============================================================================

def run_validation_and_analyze(validator):
    """
    Run validation and provide detailed analysis of results
    """
    logger.info("Running validation...")
    
    # Run validation
    validation_result = validator.validate()
    
    # Analyze results
    logger.info("🔍 Validation Results Analysis:")
    logger.info(f"Overall Success: {validation_result.success}")
    logger.info(f"Total Expectations: {len(validation_result.results)}")
    
    # Count successes and failures
    successful_expectations = sum(1 for result in validation_result.results if result.success)
    failed_expectations = len(validation_result.results) - successful_expectations
    
    logger.info(f"✅ Successful Expectations: {successful_expectations}")
    logger.info(f"❌ Failed Expectations: {failed_expectations}")
    
    # Detailed results
    print("\n📊 DETAILED VALIDATION RESULTS:")
    print("=" * 60)
    
    for i, result in enumerate(validation_result.results, 1):
        expectation_type = result.expectation_config.expectation_type
        column = result.expectation_config.kwargs.get('column', 'N/A')
        status = "✅ PASS" if result.success else "❌ FAIL"
        
        print(f"{i:2d}. {status} | {expectation_type:<35} | Column: {column}")
        
        if not result.success:
            # Show failure details
            print(f"     └─ Details: {result.result}")
    
    # Summary statistics
    if hasattr(validation_result, 'statistics'):
        print(f"\n📈 Validation Statistics:")
        print(f"Success Rate: {(successful_expectations / len(validation_result.results)) * 100:.1f}%")
    
    return validation_result

# =============================================================================
# 6. COMPREHENSIVE EXAMPLE WITH SAMPLE DATA
# =============================================================================

def comprehensive_great_expectations_example():
    """
    Complete example demonstrating Great Expectations with Spark DataFrames
    """
    print("🚀 COMPREHENSIVE GREAT EXPECTATIONS + PYSPARK EXAMPLE")
    print("=" * 60)
    
    try:
        # Step 1: Create sample data
        print("\n1️⃣ Creating Sample Dataset...")
        df = create_sample_credit_card_data(num_records=1000)
        
        # Step 2: Setup Great Expectations
        print("\n2️⃣ Setting up Great Expectations...")
        context = setup_great_expectations_context()
        suite = create_expectation_suite(context)
        
        # Step 3: Create Validator from Spark DataFrame
        print("\n3️⃣ Creating Validator from Spark DataFrame...")
        validator, batch_request = create_ge_validator_from_spark_df(df, context, suite)
        
        # Step 4: Add expectations
        print("\n4️⃣ Adding Expectations...")
        add_basic_data_quality_expectations(validator)
        add_business_rule_expectations(validator)
        add_statistical_expectations(validator)
        
        # Step 5: Run validation
        print("\n5️⃣ Running Validation...")
        validation_result = run_validation_and_analyze(validator)
        
        # Step 6: Show data quality summary
        print("\n6️⃣ Data Quality Summary...")
        show_data_quality_summary(df, validation_result)
        
        # Step 7: Export results
        print("\n7️⃣ Exporting Results...")
        export_validation_results(validation_result)
        
        return df, validator, validation_result
        
    except Exception as e:
        logger.error(f"❌ Error in comprehensive example: {str(e)}")
        raise

def show_data_quality_summary(df, validation_result):
    """
    Show comprehensive data quality summary
    """
    print("📊 DATA QUALITY SUMMARY:")
    print("-" * 40)
    
    # Basic DataFrame info
    print(f"Total Records: {df.count():,}")
    print(f"Total Columns: {len(df.columns)}")
    
    # Null value analysis
    print("\n🔍 Null Value Analysis:")
    null_counts = df.select([
        sum(col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]).collect()[0]
    
    for column, null_count in null_counts.asDict().items():
        null_percentage = (null_count / df.count()) * 100
        print(f"  {column:<25}: {null_count:>6} nulls ({null_percentage:>5.1f}%)")
    
    # Validation summary
    total_expectations = len(validation_result.results)
    passed_expectations = sum(1 for r in validation_result.results if r.success)
    
    print(f"\n📋 Validation Summary:")
    print(f"  Total Expectations: {total_expectations}")
    print(f"  Passed: {passed_expectations}")
    print(f"  Failed: {total_expectations - passed_expectations}")
    print(f"  Success Rate: {(passed_expectations / total_expectations) * 100:.1f}%")

def export_validation_results(validation_result, output_path="/tmp/validation_results.json"):
    """
    Export validation results to JSON for further analysis
    """
    try:
        # Convert validation result to JSON-serializable format
        results_summary = {
            "validation_timestamp": datetime.now().isoformat(),
            "overall_success": validation_result.success,
            "total_expectations": len(validation_result.results),
            "successful_expectations": sum(1 for r in validation_result.results if r.success),
            "failed_expectations": sum(1 for r in validation_result.results if not r.success),
            "expectation_results": []
        }
        
        for result in validation_result.results:
            expectation_summary = {
                "expectation_type": result.expectation_config.expectation_type,
                "column": result.expectation_config.kwargs.get('column', 'N/A'),
                "success": result.success,
                "result": str(result.result) if hasattr(result, 'result') else 'N/A'
            }
            results_summary["expectation_results"].append(expectation_summary)
        
        # Write to file (in real Databricks, you'd write to DBFS)
        with open(output_path, 'w') as f:
            json.dump(results_summary, f, indent=2, default=str)
        
        print(f"✅ Validation results exported to: {output_path}")
        
    except Exception as e:
        logger.warning(f"Could not export results: {str(e)}")

# =============================================================================
# 7. ADDITIONAL UTILITY FUNCTIONS
# =============================================================================

def validate_multiple_dataframes():
    """
    Example of validating multiple DataFrames with different expectation suites
    """
    logger.info("Validating multiple DataFrames...")
    
    context = setup_great_expectations_context()
    
    # Create different datasets
    bronze_df = create_sample_credit_card_data(500)
    silver_df = bronze_df.filter(col("amount") > 0).filter(col("customer_id").isNotNull())
    
    # Create different suites for different data layers
    bronze_suite = create_expectation_suite(context, "bronze_layer_suite")
    silver_suite = create_expectation_suite(context, "silver_layer_suite")
    
    # Validate bronze layer
    bronze_validator, _ = create_ge_validator_from_spark_df(bronze_df, context, bronze_suite, "bronze_data")
    add_basic_data_quality_expectations(bronze_validator)
    bronze_result = bronze_validator.validate()
    
    # Validate silver layer
    silver_validator, _ = create_ge_validator_from_spark_df(silver_df, context, silver_suite, "silver_data")
    add_basic_data_quality_expectations(silver_validator)
    add_business_rule_expectations(silver_validator)
    silver_result = silver_validator.validate()
    
    print(f"Bronze Layer Validation: {'✅ PASS' if bronze_result.success else '❌ FAIL'}")
    print(f"Silver Layer Validation: {'✅ PASS' if silver_result.success else '❌ FAIL'}")
    
    return bronze_result, silver_result

def profile_dataframe_with_ge(df):
    """
    Use Great Expectations to profile a DataFrame and suggest expectations
    """
    logger.info("Profiling DataFrame with Great Expectations...")
    
    context = setup_great_expectations_context()
    suite = create_expectation_suite(context, "profiling_suite")
    validator, _ = create_ge_validator_from_spark_df(df, context, suite, "profiling_data")
    
    # Basic profiling expectations
    for column in df.columns:
        # Column existence
        validator.expect_column_to_exist(column)
        
        # Check data type
        if df.schema[column].dataType == StringType():
            # String column profiling
            validator.expect_column_values_to_not_be_null(column, mostly=0.8)
            validator.expect_column_value_lengths_to_be_between(column, min_value=1, max_value=1000, mostly=0.9)
        
        elif df.schema[column].dataType in [IntegerType(), DoubleType(), FloatType()]:
            # Numeric column profiling
            validator.expect_column_values_to_not_be_null(column, mostly=0.9)
            # Add min/max bounds based on actual data (you'd calculate these)
    
    profiling_result = validator.validate()
    
    print(f"📊 DataFrame Profiling Complete:")
    print(f"   Columns Profiled: {len(df.columns)}")
    print(f"   Expectations Generated: {len(profiling_result.results)}")
    
    return profiling_result

# =============================================================================
# 8. MAIN EXECUTION
# =============================================================================

if __name__ == "__main__":
    print("🎯 PYSPARK + GREAT EXPECTATIONS COMPLETE EXAMPLE")
    print("=" * 70)
    
    try:
        # Run comprehensive example
        df, validator, validation_result = comprehensive_great_expectations_example()
        
        print("\n🎉 EXAMPLE COMPLETED SUCCESSFULLY!")
        print(f"✅ DataFrame Shape: {df.count()} rows × {len(df.columns)} columns")
        print(f"✅ Validation Success: {validation_result.success}")
        
        # Additional examples
        print("\n🔄 Running Additional Examples...")
        
        # Multiple DataFrame validation
        bronze_result, silver_result = validate_multiple_dataframes()
        
        # DataFrame profiling
        profiling_result = profile_dataframe_with_ge(df)
        
        print("\n🏁 ALL EXAMPLES COMPLETED!")
        
    except Exception as e:
        logger.error(f"❌ Example failed: {str(e)}")
        raise
    
    finally:
        # Clean up
        spark.stop()
        print("🧹 Spark session stopped")