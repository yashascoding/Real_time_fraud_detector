from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


TRANSACTION_SCHEMA = StructType([
    StructField("txn_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("currency", StringType(), True),
    StructField("timestamp", TimestampType(), False),
    StructField("merchant_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("is_new_device", BooleanType(), True),
    StructField("failed_logins", IntegerType(), True),
    StructField("ip_reputation", DoubleType(), True),
    StructField("vpn_flag", BooleanType(), True),
    StructField("blacklisted_ip", BooleanType(), True),
    StructField("merchant_risk", DoubleType(), True),
    StructField("amount_to_account_avg", DoubleType(), True),
    StructField("txn_count_60m", IntegerType(), True),
    StructField("failed_logins_before_txn", IntegerType(), True),
    StructField("hour_of_day", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
    StructField("is_weekend", IntegerType(), True),
    StructField("is_odd_hour", IntegerType(), True),
    StructField("merchant_risk_score", DoubleType(), True),
    StructField("is_high_risk_merchant", IntegerType(), True),
    StructField("merchant_chargeback_rate", DoubleType(), True),
    StructField("distinct_devices_7d", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("home_distance_km", DoubleType(), True),
    StructField("prev_txn_distance_km", DoubleType(), True),
    StructField("minutes_since_last_txn", DoubleType(), True),
    StructField("implied_speed_kmh", DoubleType(), True),
    StructField("is_foreign_txn", IntegerType(), True),
    StructField("account_age_days", IntegerType(), True),
    StructField("login_count_24h", IntegerType(), True),
    StructField("failed_logins_24h", IntegerType(), True),
    StructField("session_duration_sec", IntegerType(), True),
    StructField("avg_amount_30d", DoubleType(), True),
    StructField("amount_std_30d", DoubleType(), True),
    StructField("amount_to_avg_ratio", DoubleType(), True),
    StructField("amount_zscore", DoubleType(), True),
    StructField("txn_count_10min", IntegerType(), True),
    StructField("txn_count_1h", IntegerType(), True),
    StructField("txn_count_24h", IntegerType(), True),
    StructField("distinct_merchants_24h", IntegerType(), True),
    StructField("ip_geo_mismatch", IntegerType(), True),
    StructField("ip_risk_score", DoubleType(), True),
    StructField("is_anonymised_network", IntegerType(), True),
    StructField("rule_impossible_travel", IntegerType(), True),
    StructField("rule_new_device_high_amount", IntegerType(), True),
])

DEVICE_SCHEMA = StructType([
    StructField("device_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("os", StringType(), True),
    StructField("is_new_device", BooleanType(), True),
    StructField("timestamp", TimestampType(), False),
])

LOCATION_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("txn_id", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("ip_country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("timestamp", TimestampType(), False),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("category", StringType(), True),
    StructField("risk_score", DoubleType(), True),
    StructField("country", StringType(), True),
])

BEHAVIOUR_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("txn_id", StringType(), True),
    StructField("login_time", TimestampType(), True),
    StructField("session_length", DoubleType(), True),
    StructField("failed_logins", IntegerType(), True),
    StructField("typing_speed", DoubleType(), True),
    StructField("timestamp", TimestampType(), False),
])

NETWORK_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("txn_id", StringType(), True),
    StructField("ip_reputation", DoubleType(), True),
    StructField("vpn_flag", BooleanType(), True),
    StructField("blacklisted_ip", BooleanType(), True),
    StructField("timestamp", TimestampType(), False),
])
