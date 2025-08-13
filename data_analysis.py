# To Run:
# spark-submit data_analysis.py

import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():

    spark = SparkSession.builder \
        .appName("MerchantTransactionAnalysis") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .master("local[*]") \
        .getOrCreate()


    base_path = os.path.dirname(os.path.abspath(__file__))
    transactions_path = os.path.join(base_path, "data/historical_transactions.parquet")
    merchants_path = os.path.join(base_path, "data/merchants.csv")

    try:
        hist_trans_df = spark.read.parquet(transactions_path)
        merchants_df = spark.read.csv(merchants_path, header=True, inferSchema=True)
    except Exception as e:
        print(f"Error loading data. Make sure the 'data' directory and files exist. {e}")
        spark.stop()
        return

    merchants_to_join = merchants_df.drop("city_id", "state_id", "merchant_category_id", "subsector_id")
    df = hist_trans_df.join(merchants_to_join, "merchant_id", "left")


    df = df.withColumn("merchant_name", F.coalesce(F.col("merchant_name"), F.col("merchant_id")))
    df = df.fillna("Unknown category", subset=["category"])


    df = df.withColumn("month_year", F.date_format(F.col("purchase_date"), "MMM yyyy"))
    df = df.withColumn("hour", F.hour(F.col("purchase_date")))

    df.cache()
    print("Data cleaning and preparation complete.")
    df.printSchema()

    # Task1
    print("\n--- Task 1: Top 5 Merchants by Purchase Amount (per Month/City) ---")

    merchant_monthly_sales = df.groupBy("month_year", "city_id", "merchant_name") \
        .agg(
        F.sum("purchase_amount").alias("purchase_total"),
        F.count("*").alias("no_of_sales")
    )

    window_spec_task1 = Window.partitionBy("month_year", "city_id") \
        .orderBy(F.col("purchase_total").desc())

    top5_merchants = merchant_monthly_sales.withColumn("rank", F.rank().over(window_spec_task1)) \
        .filter(F.col("rank") <= 5) \
        .select("month_year", "city_id", "merchant_name", "purchase_total", "no_of_sales") \
        .orderBy("month_year", "city_id", F.col("purchase_total").desc())

    top5_merchants.show(truncate=False)

    #Task2
    print("\n--- Task 2: Average Sale Amount by Merchant and State ---")

    avg_sale_by_state = df.groupBy("merchant_name", "state_id") \
        .agg(F.avg("purchase_amount").alias("average_amount")) \
        .orderBy(F.col("average_amount").desc())

    avg_sale_by_state.show(truncate=False)

    #Task3
    print("\n--- Task 3: Top 3 Sales Hours by Product Category ---")


    category_hourly_sales = df.groupBy("category", "hour") \
        .agg(F.sum("purchase_amount").alias("total_sales"))


    window_spec_task3 = Window.partitionBy("category").orderBy(F.col("total_sales").desc())


    top3_hours_by_category = category_hourly_sales.withColumn("rank", F.rank().over(window_spec_task3)) \
        .filter(F.col("rank") <= 3) \
        .select("category", "hour") \
        .orderBy("category", F.col("hour"))

    top3_hours_by_category.show(truncate=False)

    #Task4
    print("\n--- Task 4: Popularity Analysis (City and Category) ---")


    city_popularity = df.groupBy("city_id") \
        .agg(F.count("*").alias("total_transactions")) \
        .orderBy(F.col("total_transactions").desc())

    print("Top 10 Most Popular Cities by Transaction Count:")
    city_popularity.show(10, truncate=False)

    top_cities = [row.city_id for row in city_popularity.take(5)]

    city_category_sales = df.filter(F.col("city_id").isin(top_cities)) \
        .groupBy("city_id", "category") \
        .agg(F.count("*").alias("transaction_count"))

    window_spec_task4 = Window.partitionBy("city_id").orderBy(F.col("transaction_count").desc())

    top_category_per_city = city_category_sales.withColumn("rank", F.rank().over(window_spec_task4)) \
        .filter(F.col("rank") == 1) \
        .select("city_id", "category", "transaction_count") \
        .orderBy(F.col("transaction_count").desc())

    print("Most Popular Category in Top 5 Cities:")
    top_category_per_city.show(truncate=False)

    #Task5
    print("\n--- Task 5: Data for Business Advice ---")

    # a
    print("Insight for 5a: Top cities by transaction volume are shown in Task 4.")

    # b
    top_categories_overall = df.groupBy("category") \
        .agg(F.count("*").alias("total_transactions")) \
        .orderBy(F.col("total_transactions").desc())

    print("Insight for 5b: Overall Top 5 Most Popular Categories:")
    top_categories_overall.show(5, truncate=False)

    # c
    monthly_sales_trends = df.groupBy("month_year") \
        .agg(F.sum("purchase_amount").alias("total_sales")) \
        .orderBy("month_year")  # Ordering by month to see the trend

    print("Insight for 5c: Monthly Sales Trends:")
    monthly_sales_trends.show(24, truncate=False)

    # d
    print("Insight for 5d: Top sales hours per category are shown in Task 3.")

    # e
    installments_impact = df.groupBy("installments") \
        .agg(
        F.avg("purchase_amount").alias("avg_purchase_amount"),
        F.count("*").alias("num_transactions"),
        F.sum("purchase_amount").alias("total_purchase_amount")
    )

    print("Insight for 5e: Impact of Installments on Sales:")
    installments_impact.show(truncate=False)

    df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()