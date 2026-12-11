from pyspark.sql import SparkSession

#membuat koneksi Spark
spark = SparkSession.builder \
    .appName("AmazonAppliancesDataInspection") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-master") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .getOrCreate()

#membaca dataset dari HDFS
df = spark.read.json("hdfs://namenode:8020/user/hadoop/raw/Appliances.jsonl")

#menampilkan struktur data
print("=== STRUKTUR DATA ===")
df.printSchema()

#menampilkan jumlah baris dan kolom
print("=== UKURAN DATA ===")
print("Jumlah baris:", df.count())
print("Jumlah kolom:", len(df.columns))

#menampilkan beberapa data
print("=== CONTOH DATA ===")
df.show(5, truncate=80)

spark.stop()
