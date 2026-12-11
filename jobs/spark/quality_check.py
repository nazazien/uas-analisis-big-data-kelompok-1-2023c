from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, min, max, sum

spark = SparkSession.builder \
    .appName("AmazonAppliancesQualityCheck") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-master") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .getOrCreate()

df = spark.read.json("hdfs://namenode:8020/user/hadoop/raw/Appliances.jsonl")

print("=== MISSING VALUES ===")
missing_expr = [
    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in df.columns
]
df.select(*missing_expr).show(truncate=False)

print("=== NILAI MINIMUM DAN MAKSIMUM ===")
df.select(
    min("rating").alias("rating_min"),
    max("rating").alias("rating_max"),
    min("helpful_vote").alias("helpful_vote_min"),
    max("helpful_vote").alias("helpful_vote_max"),
    min("timestamp").alias("timestamp_min"),
    max("timestamp").alias("timestamp_max")
).show()

print("=== DISTRIBUSI RATING ===")
df.createOrReplaceTempView("amazon_reviews") #memeriksa distribusi rating menggunakan Spark SQL
spark.sql("""
    SELECT
        rating,
        COUNT(*) AS jumlah_review
    FROM amazon_reviews
    GROUP BY rating
    ORDER BY rating
""").show()

print("=== DUPLIKASI DATA ===")
total_data = df.count()
unique_data = df.dropDuplicates().count()

print("Total data:", total_data)
print("Data unik:", unique_data)
print("Duplikasi:", total_data - unique_data)


#cmd run2- memeriksa duplikasi berdasarkan identitas review
print("=== DUPLIKASI BERDASARKAN IDENTITAS ===")

df.groupBy("user_id", "asin", "timestamp", "title", "text") \
    .count() \
    .filter(col("count") > 1) \
    .orderBy(col("count").desc()) \
    .show(10, truncate=80)


#cmd run3- menghitung jumlah kelompok identitas yang berulang
print("=== RINGKASAN DUPLIKASI IDENTITAS ===")

duplicate_identity = df.groupBy(
    "user_id", "asin", "timestamp", "title", "text"
).count().filter(col("count") > 1)

jumlah_kelompok = duplicate_identity.count()
jumlah_baris_berulang = duplicate_identity.selectExpr("SUM(count) AS total").first()["total"]
jumlah_baris_tambahan = duplicate_identity.selectExpr("SUM(count - 1) AS total").first()["total"]
print("Jumlah kelompok berulang:", jumlah_kelompok)
print("Total baris dalam kelompok berulang:", jumlah_baris_berulang)
print("Jumlah baris tambahan:", jumlah_baris_tambahan)

spark.stop()