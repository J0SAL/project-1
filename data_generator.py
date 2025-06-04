# Credit Card Transaction Data Generator
# Run this in a Databricks notebook to generate sample data

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import uuid
import random
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def generate_credit_card_data(date_str, num_records=10000):
    """
    Generate realistic credit card transaction data for a given date
    
    Args:
        date_str (str): Date in 'YYYY-MM-DD' format
        num_records (int): Number of transactions to generate
    
    Returns:
        pandas.DataFrame: Generated transaction data
    """
    
    # Set seed for reproducibility while maintaining daily variation
    np.random.seed(hash(date_str) % 2**32)
    random.seed(hash(date_str) % 2**32)
    
    # Merchant data for realistic transactions
    merchants = {
        'Online Retail': ['Amazon', 'eBay', 'Etsy', 'Wayfair', 'Overstock'],
        'Grocery': ['Walmart', 'Target', 'Kroger', 'Safeway', 'Whole Foods'],
        'Gas Station': ['Shell', 'BP', 'Exxon', 'Chevron', 'Mobil'],
        'Restaurant': ['McDonald\'s', 'Starbucks', 'Subway', 'KFC', 'Pizza Hut'],
        'Department Store': ['Macy\'s', 'Nordstrom', 'JCPenney', 'Kohl\'s', 'Sears'],
        'Electronics': ['Best Buy', 'Apple Store', 'GameStop', 'RadioShack', 'Fry\'s'],
        'Home Improvement': ['Home Depot', 'Lowe\'s', 'Menards', 'Ace Hardware', 'Harbor Freight']
    }
    
    # Generate base transaction data
    categories = list(merchants.keys())
    selected_categories = np.random.choice(categories, num_records)
    
    merchant_names = []
    for category in selected_categories:
        merchant_names.append(np.random.choice(merchants[category]))
    
    # Generate transaction amounts with realistic distribution
    # Most transactions are small, few are large
    amounts = np.concatenate([
        np.random.exponential(25, int(num_records * 0.6)),  # Small transactions
        np.random.exponential(75, int(num_records * 0.3)),  # Medium transactions
        np.random.exponential(200, int(num_records * 0.1))  # Large transactions
    ])[:num_records]
    
    # Generate realistic time distribution (more transactions during business hours)
    hours = np.random.choice(24, num_records, p=[
        0.01, 0.01, 0.01, 0.01, 0.01, 0.02,  # 0-5 AM (low activity)
        0.03, 0.04, 0.05, 0.06, 0.07, 0.08,  # 6-11 AM (morning increase)
        0.09, 0.08, 0.07, 0.06, 0.05, 0.06,  # 12-5 PM (afternoon peak)
        0.07, 0.06, 0.05, 0.04, 0.03, 0.02   # 6-11 PM (evening decline)
    ])
    
    data = {
        'transaction_id': [str(uuid.uuid4()) for _ in range(num_records)],
        'card_number': [f"****-****-****-{random.randint(1000, 9999)}" for _ in range(num_records)],
        'merchant_name': merchant_names,
        'merchant_category': selected_categories,
        'amount': np.round(amounts, 2),
        'currency': ['USD'] * num_records,
        'transaction_date': [date_str] * num_records,
        'transaction_time': [
            f"{hours[i]:02d}:{random.randint(0, 59):02d}:{random.randint(0, 59):02d}"
            for i in range(num_records)
        ],
        'customer_id': [f"CUST_{random.randint(10000, 99999)}" for _ in range(num_records)],
        'customer_age': np.random.normal(40, 15, num_records).astype(int).clip(18, 80),
        'customer_location': np.random.choice([
            'New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix',
            'Philadelphia', 'San Antonio', 'San Diego', 'Dallas', 'San Jose',
            'Austin', 'Jacksonville', 'Fort Worth', 'Columbus', 'Charlotte',
            'San Francisco', 'Indianapolis', 'Seattle', 'Denver', 'Boston'
        ], num_records),
        'is_weekend': [1 if datetime.strptime(date_str, '%Y-%m-%d').weekday() >= 5 else 0] * num_records,
        'payment_method': np.random.choice(['Credit', 'Debit'], num_records, p=[0.7, 0.3]),
        'authorization_code': [f"AUTH{random.randint(100000, 999999)}" for _ in range(num_records)],
        'merchant_id': [f"MID_{random.randint(10000, 99999)}" for _ in range(num_records)]
    }
    
    # Add fraudulent transactions (2% of total)
    fraud_indices = np.random.choice(num_records, size=int(num_records * 0.02), replace=False)
    
    # Characteristics of fraudulent transactions
    for idx in fraud_indices:
        # Higher amounts
        data['amount'][idx] = np.random.uniform(500, 2000)
        # Unusual hours (late night/early morning)
        if np.random.random() < 0.7:
            data['transaction_time'][idx] = f"{random.randint(0, 5):02d}:{random.randint(0, 59):02d}:{random.randint(0, 59):02d}"
        # Different location pattern
        if np.random.random() < 0.5:
            data['customer_location'][idx] = np.random.choice(['Unknown', 'International', 'Remote'])
    
    df = pd.DataFrame(data)
    
    # Add fraud labels
    df['is_fraud'] = 0
    df.loc[fraud_indices, 'is_fraud'] = 1
    
    # Add derived fields
    df['transaction_hour'] = df['transaction_time'].str[:2].astype(int)
    df['is_high_risk_hour'] = ((df['transaction_hour'] <= 5) | (df['transaction_hour'] >= 23)).astype(int)
    df['amount_category'] = pd.cut(df['amount'], 
                                  bins=[0, 20, 100, 500, float('inf')], 
                                  labels=['Low', 'Medium', 'High', 'Very High'])
    
    return df

def upload_to_azure_blob(df, date_str, storage_account_name, container_name):
    """
    Upload generated data to Azure Blob Storage
    
    Args:
        df (pd.DataFrame): Data to upload
        date_str (str): Date string for partitioning
        storage_account_name (str): Azure storage account name
        container_name (str): Container name
    """
    
    date_obj = datetime.strptime(date_str, '%Y-%m-%d')
    
    # Create partitioned path
    blob_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/raw-data/year={date_obj.year}/month={date_obj.month:02d}/day={date_obj.day:02d}/transactions_{date_str}.json"
    
    # Convert to Spark DataFrame
    spark_df = spark.createDataFrame(df)
    
    # Write to blob storage as JSON
    (spark_df
     .coalesce(1)  # Single file per day
     .write
     .mode("overwrite")
     .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
     .json(blob_path))
    
    print(f"✅ Uploaded {len(df)} records for {date_str} to {blob_path}")

# Main execution
if __name__ == "__main__":
    # Configuration - Update these values
    STORAGE_ACCOUNT_NAME = "your_storage_account_name"
    CONTAINER_NAME = "credit-card-data"
    DAYS_TO_GENERATE = 30
    RECORDS_PER_DAY = 10000
    
    print("🚀 Starting credit card transaction data generation...")
    print(f"📊 Generating {DAYS_TO_GENERATE} days of data with {RECORDS_PER_DAY} records per day")
    
    # Generate data for the last N days
    start_date = datetime.now() - timedelta(days=DAYS_TO_GENERATE)
    
    for i in range(DAYS_TO_GENERATE):
        current_date = start_date + timedelta(days=i)
        date_str = current_date.strftime('%Y-%m-%d')
        
        print(f"📅 Generating data for {date_str}...")
        
        # Generate data for the current date
        df = generate_credit_card_data(date_str, RECORDS_PER_DAY)
        
        # Upload to Azure Blob Storage
        try:
            upload_to_azure_blob(df, date_str, STORAGE_ACCOUNT_NAME, CONTAINER_NAME)
        except Exception as e:
            print(f"❌ Error uploading data for {date_str}: {str(e)}")
            continue
    
    print("✅ Data generation completed!")
    print(f"📈 Total records generated: {DAYS_TO_GENERATE * RECORDS_PER_DAY:,}")
    
    # Generate summary statistics
    print("\n📊 Data Generation Summary:")
    print(f"   • Time period: {start_date.strftime('%Y-%m-%d')} to {(start_date + timedelta(days=DAYS_TO_GENERATE-1)).strftime('%Y-%m-%d')}")
    print(f"   • Total days: {DAYS_TO_GENERATE}")
    print(f"   • Records per day: {RECORDS_PER_DAY:,}")
    print(f"   • Total records: {DAYS_TO_GENERATE * RECORDS_PER_DAY:,}")
    print(f"   • Expected fraud records: {int(DAYS_TO_GENERATE * RECORDS_PER_DAY * 0.02):,} (2%)")
    print(f"   • Storage location: abfss://{CONTAINER_NAME}@{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net/raw-data/")