# Analisis Kepuasan Pelanggan Amazon Reviews 2023 Menggunakan Hadoop dan Apache Spark

## Deskripsi Proyek

Proyek ini merupakan implementasi Big Data untuk menganalisis kepuasan pelanggan dan mengidentifikasi indikasi permasalahan produk pada kategori Appliances berdasarkan dataset Amazon Reviews 2023.

Pemrosesan data dilakukan menggunakan Hadoop dan Apache Spark dalam lingkungan Docker. Hadoop HDFS digunakan sebagai distributed storage, Hadoop MapReduce untuk pemrosesan WordCount, serta Apache Spark untuk data cleaning, preprocessing, analisis, dan penyimpanan hasil dalam format Parquet.

## Tujuan Analisis

Proyek ini memiliki tiga fokus analisis utama:

1. **Tren Kepuasan Pelanggan**  
   Menganalisis jumlah ulasan, rata-rata rating, serta persentase sentimen positif, netral, dan negatif berdasarkan periode bulanan.

2. **Indikasi Ketidakpuasan Produk**  
   Mengidentifikasi produk dengan proporsi ulasan negatif tertinggi berdasarkan jumlah dan persentase ulasan negatif.

3. **Helpfulness Ulasan**  
   Menganalisis jumlah helpful vote berdasarkan rating dan status verified purchase untuk memahami pola ulasan yang dianggap bermanfaat oleh pengguna.

Selain itu, Hadoop MapReduce digunakan untuk menghitung frekuensi kata pada teks ulasan menggunakan pendekatan WordCount.

## Teknologi yang Digunakan

- Docker dan Docker Compose
- Apache Hadoop 3.4.2
- Hadoop HDFS
- Hadoop YARN
- Hadoop MapReduce
- Apache Spark 3.5.9
- PySpark
- Spark SQL
- Python
- Jupyter Notebook
- Parquet

## Dataset

Dataset yang digunakan adalah **Amazon Reviews 2023 – Appliances Category**.

Sumber dataset: https://amazon-reviews-2023.github.io/

Informasi dataset:
- Jumlah data awal: 2.128.605 ulasan
- Ukuran file: sekitar 886 MiB
- Format: JSON Lines (`.jsonl`)
- Jumlah atribut: 10 kolom
- Kategori: Appliances

Dataset tidak disertakan dalam repository karena ukuran file yang besar. Pengguna perlu mengunduh dataset dari sumber resmi dan meletakkannya pada folder `data/` dengan nama `Appliances.jsonl`.

## Struktur Proyek

```text
UAS-Analisis-Big-Data/
├── config/
│   └── hadoop.env
├── data/
│   └── Appliances.jsonl
├── jobs/
│   ├── arsip-run-cmd/
│   ├── mapreduce/
│   │   ├── mapper.py
│   │   └── reducer.py
│   └── spark/
│       ├── 01_data_cleaning.ipynb
│       ├── analisis_kepuasan_pelanggan.ipynb
│       ├── inspect_data.py
│       └── quality_check.py
├── report/
├── docker-compose.yml
├── .gitignore
└── README.md
```

## Arsitektur Sistem

Layanan yang dijalankan menggunakan Docker Compose terdiri dari:

| Layanan | Fungsi |
|---|---|
| NameNode | Mengelola metadata HDFS |
| DataNode | Menyimpan data pada HDFS |
| ResourceManager | Mengelola resource YARN |
| NodeManager | Menjalankan container aplikasi YARN |
| Spark Master | Mengelola aplikasi Spark |
| Spark Worker | Menjalankan tugas pemrosesan Spark |

## Cara Menjalankan Proyek

### 1. Persiapan

Pastikan perangkat telah memiliki:
- Docker Desktop dengan WSL2 backend.
- Docker Compose.
- Visual Studio Code (opsional, untuk membuka notebook).

### 2. Menyiapkan Dataset

Unduh dataset kategori Appliances dari sumber Amazon Reviews 2023, kemudian letakkan file pada:

```text
data/Appliances.jsonl
```

### 3. Menjalankan Layanan

Buka terminal pada direktori utama proyek, kemudian jalankan:

```bash
docker compose up -d
```

Periksa status seluruh layanan:

```bash
docker compose ps
```

### 4. Memasukkan Dataset ke HDFS

Buat direktori penyimpanan:

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
```

Masukkan dataset:

```bash
docker compose exec namenode hdfs dfs -put /data/Appliances.jsonl /user/hadoop/raw/
```

### 5. Menjalankan MapReduce

Jalankan Hadoop Streaming untuk proses WordCount:

```bash
docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -files /opt/jobs/mapreduce/mapper.py,/opt/jobs/mapreduce/reducer.py -mapper "python mapper.py" -reducer "python reducer.py" -input /user/hadoop/raw/Appliances.jsonl -output /user/hadoop/output/wordcount
```

### 6. Menjalankan Analisis Spark

Notebook utama analisis:

```text
jobs/spark/analisis_kepuasan_pelanggan.ipynb
```

Notebook tersebut mencakup:
- Pemeriksaan environment dan koneksi layanan.
- Pembacaan dataset dari HDFS.
- Data cleaning dan preprocessing.
- Analisis tren kepuasan pelanggan.
- Analisis indikasi ketidakpuasan produk.
- Analisis helpfulness ulasan.
- Penyimpanan hasil analisis dalam format Parquet pada HDFS.

## Hasil Pemrosesan

Hasil pemrosesan disimpan pada HDFS dengan struktur berikut:

```text
/user/hadoop/
├── raw/
│   └── Appliances.jsonl
├── processed/
│   └── appliances_cleaned/
└── output/
    ├── wordcount/
    ├── monthly_satisfaction/
    ├── product_dissatisfaction/
    ├── helpfulness_analysis/
    └── rating_distribution/
```

Dataset setelah cleaning menghasilkan 2.105.949 baris dan 13 kolom.

Hasil analisis disimpan dalam format Parquet agar dapat dibaca kembali dan digunakan pada tahap pemrosesan selanjutnya.

## Antarmuka Layanan

Selama layanan berjalan, beberapa antarmuka dapat diakses melalui browser:

| Layanan | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |

## Catatan

- Dataset tidak disertakan dalam repository.
- Hasil pemrosesan disimpan pada HDFS di lingkungan Docker.
- Jalur dan konfigurasi layanan mengikuti `docker-compose.yml` dan `config/hadoop.env`.

## Tim

**Kelompok 1 – Kelas 2023C**

- Naza Sulthoniyah Wahda (23031554026)
- Aghasi Yanda Wafa Azizah (23031554039)
- Salsabilla Indah Rahmawati (23031554193)
- Saira Nashwa Ramadhani (23031554237)
