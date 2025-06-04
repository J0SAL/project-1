-- =====================================================================
-- DATABRICKS DASHBOARD SQL QUERIES
-- Credit Card Transaction Analytics Dashboard
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. DAILY TRANSACTION TRENDS (Line Chart)
-- Shows transaction volume, amount, and fraud trends over time
-- ---------------------------------------------------------------------
SELECT 
    transaction_date,
    SUM(transaction_count) as total_transactions,
    ROUND(SUM(total_amount), 2) as total_amount,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    SUM(unique_customers) as unique_customers,
    ROUND(SUM(total_amount) / SUM(transaction_count), 2) as avg_transaction_amount
FROM credit_card_analytics.transactions.gold_daily_aggregates
WHERE transaction_date >= current_date() - INTERVAL 30 DAYS
GROUP BY transaction_date
ORDER BY transaction_date;

-- ---------------------------------------------------------------------
-- 2. TRANSACTION VOLUME BY MERCHANT CATEGORY (Bar Chart)
-- Shows which merchant categories have the highest transaction volumes
-- ---------------------------------------------------------------------
SELECT 
    merchant_category,
    SUM(transaction_count) as total_transactions,
    ROUND(SUM(total_amount), 2) as total_revenue,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    SUM(unique_customers) as unique_customers,
    ROUND(SUM(total_amount) / SUM(unique_customers), 2) as revenue_per_customer
FROM credit_card_analytics.transactions.gold_daily_aggregates
WHERE transaction_date >= current_date() - INTERVAL 7 DAYS
GROUP BY merchant_category
ORDER BY total_revenue DESC;

-- ---------------------------------------------------------------------
-- 3. HOURLY TRANSACTION PATTERNS (Heatmap)
-- Shows transaction patterns by hour of day and day type (weekend vs weekday)
-- ---------------------------------------------------------------------
SELECT 
    hour_of_day,
    CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END as day_type,
    SUM(transaction_count) as transaction_count,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    ROUND(AVG(avg_amount), 2) as avg_amount
FROM credit_card_analytics.transactions.gold_hourly_patterns
GROUP BY hour_of_day, is_weekend
ORDER BY hour_of_day, is_weekend;

-- ---------------------------------------------------------------------
-- 4. FRAUD DETECTION SUMMARY (KPI Cards and Table)
-- Key fraud metrics and recent anomalies
-- ---------------------------------------------------------------------
-- Fraud KPIs
SELECT 
    COUNT(*) as total_anomalies,
    COUNT(CASE WHEN anomaly_level = 'High' THEN 1 END) as high_risk_anomalies,
    COUNT(CASE WHEN anomaly_level = 'Medium' THEN 1 END) as medium_risk_anomalies,
    ROUND(AVG(anomaly_score), 2) as avg_anomaly_score,
    MAX(transaction_date) as latest_anomaly_date
FROM credit_card_analytics.transactions.gold_anomaly_detection
WHERE transaction_date >= current_date() - INTERVAL 7 DAYS;

-- Recent High-Risk Anomalies
SELECT 
    customer_id,
    transaction_date,
    daily_transaction_count,
    ROUND(daily_total_amount, 2) as daily_total_amount,
    ROUND(anomaly_score, 2) as anomaly_score,
    anomaly_level,
    ROUND(transaction_count_zscore, 2) as transaction_zscore,
    ROUND(amount_zscore, 2) as amount_zscore
FROM credit_card_analytics.transactions.gold_anomaly_detection
WHERE anomaly_level IN ('High', 'Medium') 
  AND transaction_date >= current_date() - INTERVAL 3 DAYS
ORDER BY anomaly_score DESC, transaction_date DESC
LIMIT 20;

-- ---------------------------------------------------------------------
-- 5. PAYMENT METHOD ANALYSIS (Pie Chart)
-- Distribution of transactions by payment method
-- ---------------------------------------------------------------------
SELECT 
    payment_method,
    SUM(transaction_count) as transaction_count,
    ROUND(SUM(total_amount), 2) as total_amount,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    ROUND(SUM(transaction_count) * 100.0 / 
          SUM(SUM(transaction_count)) OVER (), 2) as percentage_of_transactions
FROM credit_card_analytics.transactions.gold_daily_aggregates
WHERE transaction_date >= current_date() - INTERVAL 7 DAYS
GROUP BY payment_method
ORDER BY transaction_count DESC;

-- ---------------------------------------------------------------------
-- 6. GEOGRAPHIC TRANSACTION DISTRIBUTION (Map/Bar Chart)
-- Transaction volume by customer location
-- ---------------------------------------------------------------------
SELECT 
    customer_location,
    SUM(transaction_count) as total_transactions,
    ROUND(SUM(total_amount), 2) as total_amount,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    SUM(unique_customers) as unique_customers,
    ROUND(SUM(total_amount) / SUM(unique_customers), 2) as avg_spending_per_customer
FROM credit_card_analytics.transactions.gold_merchant_analysis
WHERE merchant_category IS NOT NULL
GROUP BY customer_location
ORDER BY total_amount DESC
LIMIT 15;

-- ---------------------------------------------------------------------
-- 7. WEEKEND VS WEEKDAY PATTERNS (Comparison Chart)
-- Compare transaction patterns between weekends and weekdays
-- ---------------------------------------------------------------------
SELECT 
    merchant_category,
    ROUND(AVG(CASE WHEN is_weekend = 1 THEN transaction_count END), 1) as weekend_avg_transactions,
    ROUND(AVG(CASE WHEN is_weekend = 0 THEN transaction_count END), 1) as weekday_avg_transactions,
    ROUND(AVG(CASE WHEN is_weekend = 1 THEN total_amount END), 2) as weekend_avg_amount,
    ROUND(AVG(CASE WHEN is_weekend = 0 THEN total_amount END), 2) as weekday_avg_amount,
    ROUND(AVG(CASE WHEN is_weekend = 1 THEN fraud_rate END) * 100, 2) as weekend_fraud_rate,
    ROUND(AVG(CASE WHEN is_weekend = 0 THEN fraud_rate END) * 100, 2) as weekday_fraud_rate
FROM credit_card_analytics.transactions.gold_daily_aggregates
WHERE transaction_date >= current_date() - INTERVAL 30 DAYS
GROUP BY merchant_category
HAVING weekend_avg_transactions IS NOT NULL AND weekday_avg_transactions IS NOT NULL
ORDER BY merchant_category;

-- ---------------------------------------------------------------------
-- 8. HIGH-VALUE TRANSACTION MONITORING (Alert Table)
-- Monitor high-value transactions for potential fraud
-- ---------------------------------------------------------------------
SELECT 
    transaction_id,
    customer_id,
    merchant_name,
    merchant_category,
    ROUND(amount, 2) as amount,
    transaction_datetime,
    payment_method,
    CASE WHEN is_fraud = 1 THEN 'Confirmed Fraud' 
         WHEN amount > 1000 THEN 'High Value'
         WHEN is_weekend = 1 AND hour_of_day < 6 THEN 'Suspicious Time'
         ELSE 'Normal' END as risk_category
FROM credit_card_analytics.transactions.silver_transactions
WHERE transaction_date >= current_date() - INTERVAL 1 DAYS
  AND (amount > 500 OR is_fraud = 1 OR (is_weekend = 1 AND hour_of_day < 6))
ORDER BY amount DESC, transaction_datetime DESC
LIMIT 50;

-- ---------------------------------------------------------------------
-- 9. MERCHANT PERFORMANCE COMPARISON (Multi-metric Table)
-- Compare merchant categories across multiple performance metrics
-- ---------------------------------------------------------------------
SELECT 
    merchant_category,
    SUM(transaction_count) as total_transactions,
    ROUND(SUM(total_amount), 2) as total_revenue,
    ROUND(AVG(avg_amount), 2) as avg_transaction_amount,
    ROUND(AVG(fraud_rate) * 100, 2) as fraud_rate_pct,
    SUM(unique_customers) as total_customers,
    SUM(unique_merchants) as merchant_count,
    ROUND(AVG(merchant_diversity), 1) as merchant_diversity_score,
    ROUND(SUM(total_amount) / SUM(unique_customers), 2) as revenue_per_customer,
    ROUND(SUM(transaction_count