
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Inisialisasi SparkSession
spark = SparkSession.builder \
    .appName("AmazonAppliancesDataCleaning") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-master") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .config("spark.hadoop.dfs.replication", "1") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

print("=== SPARK SESSION ===")
print("Python Version:", sys.version)
print("Spark Version:", spark.version)
print("Spark Master:", spark.sparkContext.master)
print("Application Name:", spark.sparkContext.appName)

# 1. MEMBACA DATASET

hdfs_path = "hdfs://namenode:8020/user/hadoop/raw/Appliances.jsonl"
df_raw = spark.read.json(hdfs_path)

print("=== INFORMASI DATASET ===")
print("Jumlah baris:", df_raw.count())
print("Jumlah kolom:", len(df_raw.columns))

print("=== STRUKTUR DATA ===")
df_raw.printSchema()

print("=== CONTOH DATA ===")
df_raw.show(5, truncate=100)

# 2. DATA CLEANING

total_awal = df_raw.count()
df_no_duplicates = df_raw.dropDuplicates()
total_setelah_duplikat = df_no_duplicates.count()
jumlah_duplikat = total_awal - total_setelah_duplikat

print("=== HASIL PENGHAPUSAN DUPLIKAT ===")
print("Jumlah data awal:", total_awal)
print("Jumlah data setelah penghapusan:", total_setelah_duplikat)
print("Jumlah duplikat dihapus:", jumlah_duplikat)
print("Persentase duplikat: {:.2f}%".format(
    (jumlah_duplikat / total_awal) * 100
))

# Memeriksa missing values
missing_values = df_no_duplicates.select([
    F.count(
        F.when(F.col(column).isNull(), column)
    ).alias(column)
    for column in df_no_duplicates.columns
])

print("=== JUMLAH MISSING VALUES ===")
missing_values.show(truncate=False)

# Validasi nilai
print("=== VALIDASI NILAI ===")

invalid_rating = df_no_duplicates.filter(
    (F.col("rating") < 1) | (F.col("rating") > 5)
).count()

invalid_helpful_vote = df_no_duplicates.filter(
    F.col("helpful_vote") < 0
).count()

invalid_timestamp = df_no_duplicates.filter(
    F.col("timestamp") <= 0
).count()

print("Rating di luar rentang 1-5:", invalid_rating)
print("Helpful vote negatif:", invalid_helpful_vote)
print("Timestamp tidak valid:", invalid_timestamp)

# Transformasi timestamp dan sentimen
df_clean = df_no_duplicates.withColumn(
    "review_date",
    F.to_date(
        F.from_unixtime(
            (F.col("timestamp") / 1000).cast("long")
        )
    )
)

df_clean = df_clean.withColumn(
    "review_month",
    F.date_format(F.col("review_date"), "yyyy-MM")
)

df_clean = df_clean.withColumn(
    "sentiment",
    F.when(F.col("rating") >= 4, "Positive")
     .when(F.col("rating") == 3, "Neutral")
     .when(F.col("rating") <= 2, "Negative")
)

print("=== HASIL TRANSFORMASI DATA ===")
df_clean.select(
    "rating",
    "timestamp",
    "review_date",
    "review_month",
    "sentiment"
).show(10, truncate=False)

print("Jumlah baris:", df_clean.count())
print("Jumlah kolom:", len(df_clean.columns))

# Menyimpan data hasil cleaning ke HDFS
output_path = "hdfs://namenode:8020/user/hadoop/processed/appliances_cleaned"

df_clean.write.mode("overwrite").parquet(output_path)

print("Dataset berhasil disimpan!")
print("Lokasi:", output_path)

# Verifikasi data Parquet
df_cleaned = spark.read.parquet(output_path)

print("=== VERIFIKASI DATA PARQUET ===")
print("Jumlah baris:", df_cleaned.count())
print("Jumlah kolom:", len(df_cleaned.columns))
df_cleaned.printSchema()

# Temporary view untuk Spark SQL
df_cleaned.createOrReplaceTempView("appliances_reviews")

# 3. ANALISIS TREN KEPUASAN PELANGGAN

monthly_satisfaction = spark.sql("""
    SELECT
        review_month,
        COUNT(*) AS total_reviews,
        ROUND(AVG(rating), 2) AS average_rating,
        ROUND(SUM(CASE WHEN sentiment = 'Positive' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS positive_percentage,
        ROUND(SUM(CASE WHEN sentiment = 'Neutral' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS neutral_percentage,
        ROUND(SUM(CASE WHEN sentiment = 'Negative' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS negative_percentage
    FROM appliances_reviews
    GROUP BY review_month
    ORDER BY review_month
""")

print("=== TREN KEPUASAN PELANGGAN PER BULAN ===")
monthly_satisfaction.show(20, truncate=False)
print("Jumlah periode:", monthly_satisfaction.count())

# Filter periode dengan minimal 100 ulasan
monthly_filtered = monthly_satisfaction.filter(
    F.col("total_reviews") >= 100
).orderBy("review_month")

print("Jumlah periode sebelum filter:", monthly_satisfaction.count())
print("Jumlah periode setelah filter:", monthly_filtered.count())

# Menyimpan hasil analisis bulanan
monthly_path = "hdfs://namenode:8020/user/hadoop/output/monthly_satisfaction"

monthly_satisfaction.write.mode("overwrite").parquet(monthly_path)

print("Hasil analisis bulanan berhasil disimpan!")
print("Lokasi:", monthly_path)

monthly_check = spark.read.parquet(monthly_path)
print("Jumlah periode tersimpan:", monthly_check.count())
monthly_check.show(5, truncate=False)

# Analisis perubahan tren menggunakan Spark SQL
monthly_satisfaction.createOrReplaceTempView("monthly_satisfaction_v")

monthly_trend_change = spark.sql("""
    WITH lagged AS (
        SELECT
            review_month,
            total_reviews,
            average_rating,
            positive_percentage,
            negative_percentage,
            LAG(average_rating) OVER (ORDER BY review_month) AS prev_rating,
            LAG(positive_percentage) OVER (ORDER BY review_month) AS prev_positive,
            LAG(negative_percentage) OVER (ORDER BY review_month) AS prev_negative
        FROM monthly_satisfaction_v
    )
    SELECT
        review_month,
        total_reviews,
        average_rating,
        ROUND(average_rating - prev_rating, 2) AS rating_change,
        positive_percentage,
        ROUND(positive_percentage - prev_positive, 2) AS positive_change,
        negative_percentage,
        ROUND(negative_percentage - prev_negative, 2) AS negative_change
    FROM lagged
    WHERE total_reviews >= 100
    ORDER BY review_month
""")

print("=== PERUBAHAN TREN KEPUASAN ===")
monthly_trend_change.show(24, truncate=False)

print("=== 5 KENAIKAN RATING TERBESAR ===")
monthly_trend_change.orderBy(
    F.desc("rating_change")
).show(5, truncate=False)

print("=== 5 PENURUNAN RATING TERBESAR ===")
monthly_trend_change.orderBy(
    F.asc("rating_change")
).show(5, truncate=False)

# Analisis kepuasan pelanggan tahunan
yearly_satisfaction = spark.sql("""
    SELECT
        SUBSTRING(review_month, 1, 4) AS review_year,
        COUNT(*) AS total_reviews,
        ROUND(AVG(rating), 2) AS average_rating,
        ROUND(SUM(CASE WHEN sentiment='Positive' THEN 1 ELSE 0 END)*100.0/COUNT(*), 2) AS positive_percentage,
        ROUND(SUM(CASE WHEN sentiment='Neutral' THEN 1 ELSE 0 END)*100.0/COUNT(*), 2) AS neutral_percentage,
        ROUND(SUM(CASE WHEN sentiment='Negative' THEN 1 ELSE 0 END)*100.0/COUNT(*), 2) AS negative_percentage
    FROM appliances_reviews
    GROUP BY SUBSTRING(review_month, 1, 4)
    ORDER BY review_year
""")

print("=== TREN KEPUASAN PELANGGAN PER TAHUN ===")
yearly_satisfaction.show(30, truncate=False)

# Menyimpan analisis tren
base = "hdfs://namenode:8020/user/hadoop/output/"

monthly_trend_change.write.mode("overwrite").parquet(
    base + "monthly_trend_change"
)

yearly_satisfaction.write.mode("overwrite").parquet(
    base + "yearly_satisfaction"
)

for name in ["monthly_trend_change", "yearly_satisfaction"]:
    data = spark.read.parquet(base + name)
    print(name, "->", data.count(), "baris")

# 4. ANALISIS KETIDAKPUASAN PRODUK

product_dissatisfaction = (
    df_cleaned
    .groupBy("parent_asin")
    .agg(
        F.count("*").alias("total_reviews"),
        F.sum(
            F.when(F.col("sentiment") == "Negative", 1).otherwise(0)
        ).alias("negative_reviews"),
        F.sum(
            F.when(F.col("sentiment") == "Positive", 1).otherwise(0)
        ).alias("positive_reviews"),
        F.round(F.avg("rating"), 2).alias("average_rating")
    )
    .filter(F.col("total_reviews") >= 100)
    .withColumn(
        "negative_percentage",
        F.round(
            F.col("negative_reviews") * 100 / F.col("total_reviews"),
            2
        )
    )
    .orderBy(
        F.desc("negative_percentage"),
        F.desc("negative_reviews")
    )
)

print("=== ANALISIS KETIDAKPUASAN PRODUK ===")
print("Jumlah produk yang memenuhi kriteria:", product_dissatisfaction.count())

product_dissatisfaction.select(
    "parent_asin",
    "total_reviews",
    "negative_reviews",
    "negative_percentage",
    "average_rating"
).show(10, truncate=60)

# Menyimpan hasil analisis produk
product_path = base + "product_dissatisfaction"

product_dissatisfaction.write.mode("overwrite").parquet(product_path)

print("Hasil analisis produk berhasil disimpan!")
print("Lokasi:", product_path)

product_check = spark.read.parquet(product_path)
print("Jumlah produk tersimpan:", product_check.count())
product_check.printSchema()

# Analisis detail ketidakpuasan produk
product_dissatisfaction_detail = (
    df_cleaned
    .groupBy("parent_asin")
    .agg(
        F.count("*").alias("total_reviews"),
        F.sum(F.when(F.col("rating") == 1, 1).otherwise(0)).alias("rating_1_count"),
        F.sum(F.when(F.col("rating") == 2, 1).otherwise(0)).alias("rating_2_count"),
        F.sum(F.when(F.col("rating") <= 2, 1).otherwise(0)).alias("negative_reviews"),
        F.round(F.avg("rating"), 2).alias("average_rating")
    )
    .withColumn(
        "negative_percentage",
        F.round(
            F.col("negative_reviews") * 100 / F.col("total_reviews"),
            2
        )
    )
)

print("Jumlah produk unik:", product_dissatisfaction_detail.count())

product_dissatisfaction_detail.select(
    F.round(F.avg("total_reviews"), 2).alias("rata2_ulasan_per_produk"),
    F.expr("percentile_approx(total_reviews, 0.5)").alias("median_ulasan_per_produk"),
    F.max("total_reviews").alias("ulasan_terbanyak_satu_produk")
).show(truncate=False)

top10_negative = (
    product_dissatisfaction_detail
    .filter(F.col("total_reviews") >= 100)
    .orderBy(
        F.desc("negative_percentage"),
        F.desc("negative_reviews")
    )
    .limit(10)
)

print("=== 10 PRODUK DENGAN KETIDAKPUASAN TERTINGGI ===")
top10_negative.show(truncate=False)

detail_path = base + "product_dissatisfaction_detail"

product_dissatisfaction_detail.filter(
    F.col("total_reviews") >= 100
).orderBy(
    F.desc("negative_percentage"),
    F.desc("negative_reviews")
).write.mode("overwrite").parquet(detail_path)

check = spark.read.parquet(detail_path)
print("Jumlah produk tersimpan:", check.count())
check.show(3, truncate=False)

# 5. ANALISIS HELPFULNESS ULASAN

helpfulness_analysis = spark.sql("""
    SELECT
        rating,
        verified_purchase,
        COUNT(*) AS total_reviews,
        ROUND(AVG(helpful_vote), 2) AS average_helpful_vote,
        PERCENTILE_APPROX(helpful_vote, 0.5) AS median_helpful_vote,
        SUM(helpful_vote) AS total_helpful_vote
    FROM appliances_reviews
    GROUP BY rating, verified_purchase
    ORDER BY rating, verified_purchase
""")

print("=== ANALISIS HELPFULNESS ULASAN ===")
helpfulness_analysis.show(20, truncate=False)

# Distribusi rating berdasarkan status pembelian
rating_distribution = spark.sql("""
    SELECT
        verified_purchase,
        rating,
        COUNT(*) AS total_reviews
    FROM appliances_reviews
    GROUP BY verified_purchase, rating
    ORDER BY verified_purchase, rating
""")

print("=== DISTRIBUSI RATING BERDASARKAN STATUS PEMBELIAN ===")
rating_distribution.show(20, truncate=False)

# Menyimpan hasil analisis helpfulness dan distribusi rating
helpfulness_path = base + "helpfulness_analysis"
distribution_path = base + "rating_distribution"

helpfulness_analysis.write.mode("overwrite").parquet(helpfulness_path)
rating_distribution.write.mode("overwrite").parquet(distribution_path)

print("Hasil analisis helpfulness berhasil disimpan!")
print("Lokasi:", helpfulness_path)

print("Hasil distribusi rating berhasil disimpan!")
print("Lokasi:", distribution_path)

helpfulness_check = spark.read.parquet(helpfulness_path)
distribution_check = spark.read.parquet(distribution_path)

print("Jumlah kelompok helpfulness:", helpfulness_check.count())
print("Jumlah kelompok distribusi rating:", distribution_check.count())

# 6. ANALISIS HELPFULNESS BERDASARKAN SENTIMEN

helpful_by_sentiment = spark.sql("""
    SELECT
        sentiment,
        COUNT(*) AS total_reviews,
        ROUND(AVG(helpful_vote), 2) AS average_helpful_vote,
        PERCENTILE_APPROX(helpful_vote, 0.5) AS median_helpful_vote,
        SUM(helpful_vote) AS total_helpful_vote,
        ROUND(
            SUM(CASE WHEN helpful_vote > 0 THEN 1 ELSE 0 END)*100.0/COUNT(*),
            2
        ) AS pct_reviews_with_votes
    FROM appliances_reviews
    GROUP BY sentiment
    ORDER BY CASE sentiment
        WHEN 'Positive' THEN 1
        WHEN 'Neutral' THEN 2
        ELSE 3
    END
""")

print("=== HELPFULNESS BERDASARKAN SENTIMEN ===")
helpful_by_sentiment.show(truncate=False)

helpful_sentiment_verified = spark.sql("""
    SELECT
        sentiment,
        verified_purchase,
        COUNT(*) AS total_reviews,
        ROUND(AVG(helpful_vote), 2) AS average_helpful_vote,
        SUM(helpful_vote) AS total_helpful_vote
    FROM appliances_reviews
    GROUP BY sentiment, verified_purchase
    ORDER BY CASE sentiment
        WHEN 'Positive' THEN 1
        WHEN 'Neutral' THEN 2
        ELSE 3
    END,
    verified_purchase
""")

print("=== HELPFULNESS BERDASARKAN SENTIMEN DAN STATUS PEMBELIAN ===")
helpful_sentiment_verified.show(truncate=False)

# Distribusi status pembelian
purchase_status_distribution = spark.sql("""
    SELECT
        verified_purchase,
        COUNT(*) AS total_reviews,
        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS review_percentage,
        ROUND(AVG(rating), 2) AS average_rating,
        ROUND(AVG(helpful_vote), 2) AS average_helpful_vote
    FROM appliances_reviews
    GROUP BY verified_purchase
    ORDER BY verified_purchase
""")

print("=== DISTRIBUSI STATUS PEMBELIAN ===")
purchase_status_distribution.show(truncate=False)

# Menyimpan hasil analisis sentimen ke Parquet
helpful_by_sentiment.write.mode("overwrite").parquet(
    base + "helpful_by_sentiment"
)

helpful_sentiment_verified.write.mode("overwrite").parquet(
    base + "helpful_sentiment_verified"
)

purchase_status_distribution.write.mode("overwrite").parquet(
    base + "purchase_status_distribution"
)

for name in [
    "helpful_by_sentiment",
    "helpful_sentiment_verified",
    "purchase_status_distribution"
]:
    data = spark.read.parquet(base + name)
    print(name, "->", data.count(), "baris")

# 7. EKSPOR SELURUH HASIL ANALISIS KE CSV

csv_outputs = {
    "monthly_satisfaction": monthly_satisfaction,
    "monthly_trend_change": monthly_trend_change,
    "yearly_satisfaction": yearly_satisfaction,
    "product_dissatisfaction": product_dissatisfaction,
    "product_dissatisfaction_detail": product_dissatisfaction_detail.filter(
        F.col("total_reviews") >= 100
    ).orderBy(
        F.desc("negative_percentage"),
        F.desc("negative_reviews")
    ),
    "helpfulness_analysis": helpfulness_analysis,
    "rating_distribution": rating_distribution,
    "helpful_by_sentiment": helpful_by_sentiment,
    "helpful_sentiment_verified": helpful_sentiment_verified,
    "purchase_status_distribution": purchase_status_distribution
}

csv_base_path = base + "csv/"

for name, data in csv_outputs.items():
    data.coalesce(1).write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(csv_base_path + name)

    print(name + ".csv berhasil disimpan ke HDFS")

print("Seluruh 10 hasil analisis berhasil diekspor ke CSV!")

# 8. MENGHENTIKAN SPARK SESSION

spark.stop()
print("SparkSession berhasil dihentikan!")