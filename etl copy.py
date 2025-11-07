from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, when, count
import argparse


def build_spark(app_name="etl_app"):
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow")
        .getOrCreate()
    )


def main(transactions_path, customers_path, output_path, write_transactions=False):
    spark = build_spark("customers_transactions_etl")

    # Read transactions
    trans_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(transactions_path)
    )

    # Read customers (accounts) file
    cust_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(customers_path)
    )

    # Aggregate total balance per customer and create a 'segment'
    cust_agg = (
        cust_df.withColumn("balance", col("balance").cast("double"))
        .groupBy("customer")
        .agg(_sum("balance").alias("total_balance"))
        .withColumn(
            "segment",
            when(col("total_balance") >= 1_000_000, "Platinum")
            .when(col("total_balance") >= 500_000, "Gold")
            .when(col("total_balance") >= 100_000, "Silver")
            .otherwise("Bronze"),
        )
    )

    # Filter transactions with amount > 5000
    trans_filtered = trans_df.withColumn("amount", col("amount").cast("double")).filter(col("amount") > 5000)

    # Join: transactions.customer_id == customers.customer
    joined = trans_filtered.join(cust_agg, trans_filtered.customer_id == cust_agg.customer, how="inner")

    # Aggregate by segment
    agg_by_segment = (
        joined.groupBy("segment")
        .agg(count("transaction_id").alias("transaction_count"), _sum("amount").alias("total_amount"))
        .orderBy("segment")
    )

    # Write aggregated result partitioned by segment
    agg_out = f"{output_path.rstrip('/\\')}" + "/aggregated_by_segment"
    try:
        agg_by_segment.write.mode("overwrite").partitionBy("segment").parquet(agg_out)
    except Exception:
        import os
        os.makedirs(agg_out, exist_ok=True)
        pdf = agg_by_segment.toPandas()
        for segment in pdf['segment'].unique():
            segment_dir = os.path.join(agg_out, f"segment={segment}")
            os.makedirs(segment_dir, exist_ok=True)
            segment_data = pdf[pdf['segment'] == segment].drop(columns=['segment'])
            segment_data.to_csv(os.path.join(segment_dir, "data.csv"), index=False)

    # Optionally also write the filtered joined transactions partitioned by segment
    if write_transactions:
        trans_out = f"{output_path.rstrip('/\\')}" + "/filtered_transactions"
        try:
            joined.write.mode("overwrite").partitionBy("segment").parquet(trans_out)
        except Exception:
            import os
            os.makedirs(trans_out, exist_ok=True)
            sample_pdf = joined.limit(1000).toPandas()
            for segment in sample_pdf['segment'].unique():
                segment_dir = os.path.join(trans_out, f"segment={segment}")
                os.makedirs(segment_dir, exist_ok=True)
                segment_data = sample_pdf[sample_pdf['segment'] == segment].drop(columns=['segment'])
                segment_data.to_csv(os.path.join(segment_dir, "sample_data.csv"), index=False)

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark ETL: join customers and transactions, filter and aggregate by segment")
    parser.add_argument("--transactions", required=False, default="A1.csv", help="Path to transactions CSV (default: A1.csv)")
    parser.add_argument("--customers", required=False, default="sectionAQ2.csv", help="Path to customers CSV (default: sectionAQ2.csv)")
    parser.add_argument("--output", required=False, default="output", help="Output directory for parquet files")
    parser.add_argument("--write-transactions", action="store_true", help="Also write filtered joined transactions partitioned by segment")

    args = parser.parse_args()
    main(args.transactions, args.customers, args.output, args.write_transactions)
