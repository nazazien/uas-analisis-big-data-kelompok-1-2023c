# Analisis Kepuasan Pelanggan dan Indikasi Permasalahan Produk Appliances Berdasarkan Amazon Reviews 2023 Menggunakan Hadoop dan Apache Spark

## Deskripsi Proyek

Proyek ini merupakan implementasi Big Data untuk menganalisis kepuasan pelanggan dan mengidentifikasi indikasi permasalahan produk pada kategori Appliances berdasarkan dataset Amazon Reviews 2023.

Pemrosesan data dilakukan menggunakan Hadoop dan Apache Spark dalam lingkungan Docker. Hadoop HDFS digunakan sebagai distributed storage, Hadoop MapReduce untuk pemrosesan WordCount, serta Apache Spark untuk data cleaning, preprocessing, analisis, dan penyimpanan hasil dalam format Parquet.

## Tujuan Analisis

Proyek ini memiliki tiga fokus analisis utama:

1. **Tren Kepuasan Pelanggan**
   Menganalisis jumlah ulasan, rata-rata rating, serta persentase sentimen positif, netral, dan negatif per bulan dan per tahun, termasuk perubahan dari bulan ke bulan (fungsi jendela `LAG`).

2. **Indikasi Ketidakpuasan Produk**
   Menghitung jumlah ulasan per produk (`parent_asin`), jumlah ulasan rating 1 dan rating 2, persentase ulasan negatif, serta 10 produk dengan proporsi ulasan negatif tertinggi (minimal 100 ulasan per produk).

3. **Helpfulness Ulasan**
   Menganalisis rata-rata rating berdasarkan status verified purchase, helpful vote berdasarkan rating, perbandingan helpful vote antara ulasan positif dan negatif, serta distribusi ulasan berdasarkan status pembelian.

Selain itu, Hadoop MapReduce digunakan untuk menghitung frekuensi kata pada teks ulasan menggunakan pendekatan WordCount (Hadoop Streaming).

Kategori sentimen ditentukan dari rating: **Positive** (rating 4-5), **Neutral** (rating 3), dan **Negative** (rating 1-2).

## Teknologi yang Digunakan

- Docker dan Docker Compose
- Apache Hadoop 3.4.2 (HDFS, YARN, MapReduce)
- Apache Spark 3.5.9 (mode standalone)
- PySpark dan Spark SQL
- Python 3
- JupyterLab, Matplotlib, pandas
- Parquet

## Dataset

Dataset yang digunakan adalah **Amazon Reviews 2023 - Appliances Category**.

Sumber dataset: https://amazon-reviews-2023.github.io/

Informasi dataset:
- Jumlah data awal: 2.128.605 ulasan
- Ukuran file hasil ekstraksi: 929.451.412 byte (sekitar 886 MiB)
- Format: JSON Lines (`.jsonl`)
- Jumlah atribut: 10 kolom (`asin`, `helpful_vote`, `images`, `parent_asin`, `rating`, `text`, `timestamp`, `title`, `user_id`, `verified_purchase`)
- Kategori: Appliances

Dataset tidak disertakan dalam repository karena ukuran file yang besar. Pengguna perlu mengunduh file ulasan kategori Appliances (`Appliances.jsonl.gz`) dari sumber resmi, meletakkannya pada folder `data/`, lalu mengekstraknya menjadi `Appliances.jsonl` (lihat langkah 2).

## Struktur Proyek

```text
uas-analisis-big-data-kelompok-1-2023c/
├── config/
│   └── hadoop.env
├── data/
│   └── Appliances.jsonl
├── docs/
│   ├── Command Prompt - pt1.txt
│   └── Command Prompt - pt2.txt
│   └── Command Prompt - pt3.txt
│   └── Command Prompt - pt4.txt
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

Notebook utama analisis adalah `jobs/spark/analisis_kepuasan_pelanggan.ipynb`.
Folder `docs/` berisi catatan perintah (log terminal) yang digunakan selama pengerjaan, dan folder `report/` disediakan untuk laporan akhir.

## Arsitektur Sistem

Layanan yang dijalankan menggunakan Docker Compose terdiri dari:

| Layanan | Fungsi |
|---|---|
| NameNode | Mengelola metadata HDFS |
| DataNode | Menyimpan data pada HDFS |
| ResourceManager | Mengelola resource YARN |
| NodeManager | Menjalankan container aplikasi YARN (MapReduce) |
| Spark Master | Mengelola aplikasi Spark; JupyterLab dijalankan di dalam container ini |
| Spark Worker | Menjalankan tugas pemrosesan Spark |

## Cara Menjalankan Proyek

### 1. Persiapan

Pastikan perangkat telah memiliki:
- Docker Desktop dengan WSL2 backend (Docker Compose sudah termasuk).
- Git.
- RAM yang cukup. Disarankan mengalokasikan sekitar 6 GB untuk Docker (Docker Desktop, Settings, Resources) dan menutup aplikasi lain yang berat saat menjalankan MapReduce dan Spark.

Unduh repository:

```bash
git clone https://github.com/nazazien/uas-analisis-big-data-kelompok-1-2023c.git
cd uas-analisis-big-data-kelompok-1-2023c
```

### 2. Menyiapkan Dataset

Letakkan `Appliances.jsonl.gz` pada folder `data/`, kemudian ekstrak menjadi `data/Appliances.jsonl`. Ekstraksi dapat dilakukan di dalam container (setelah langkah 3):

```bash
docker compose exec namenode gunzip -k /data/Appliances.jsonl.gz
```

atau menggunakan aplikasi ekstraksi di komputer (misalnya 7-Zip). Ukuran file hasil ekstraksi harus 929.451.412 byte.

### 3. Menjalankan Layanan

Buka terminal pada direktori utama proyek, kemudian jalankan:

```bash
docker compose up -d
```

Periksa status seluruh layanan (semua harus berstatus `Up`):

```bash
docker compose ps
```

Pastikan HDFS NameNode (http://localhost:9870) menampilkan 1 Live Node, dan Spark Master (http://localhost:8080) menampilkan 1 Alive Worker. Jika Alive Workers bernilai 0, jalankan `docker compose restart spark-worker`.

### 4. Memasukkan Dataset ke HDFS

Buat direktori penyimpanan:

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
```

Masukkan dataset:

```bash
docker compose exec namenode hdfs dfs -put /data/Appliances.jsonl /user/hadoop/raw/
```

Verifikasi:

```bash
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

### 5. Menjalankan MapReduce (WordCount)

Pastikan ResourceManager dan NodeManager berjalan, kemudian jalankan Hadoop Streaming:

```bash
docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -files /opt/jobs/mapreduce/mapper.py,/opt/jobs/mapreduce/reducer.py -mapper "python mapper.py" -reducer "python reducer.py" -input /user/hadoop/raw/Appliances.jsonl -output /user/hadoop/output/wordcount
```

Proses ini memerlukan beberapa menit (pada pengujian kami sekitar 8 menit). Setelah selesai, lihat sepuluh baris pertama hasilnya:

```bash
docker compose exec namenode hdfs dfs -cat /user/hadoop/output/wordcount/part-00000 | head -n 10
```

Untuk menghemat RAM sebelum menjalankan Spark, YARN dapat dihentikan karena analisis Spark memakai mode standalone:

```bash
docker compose stop resourcemanager nodemanager
```

### 6. Menjalankan Analisis Spark (JupyterLab)

Pastikan `docker-compose.yml` memetakan port `8888:8888` pada layanan `spark-master`. Jika baru menambahkannya, buat ulang layanan tersebut lalu daftarkan kembali worker:

```bash
docker compose up -d spark-master
docker compose restart spark-worker
```

Pasang JupyterLab di dalam container `spark-master`. Langkah ini perlu diulang jika container dibuat ulang:

```bash
docker compose exec -u root spark-master pip install --no-cache-dir jupyterlab matplotlib pandas pyarrow
```

Jika muncul pesan `externally-managed-environment`, tambahkan `--break-system-packages` di akhir perintah.

Jalankan JupyterLab (terminal akan terus aktif selama JupyterLab berjalan):

```bash
docker compose exec -u root spark-master jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --IdentityProvider.token="" --notebook-dir=/opt/jobs
```

Buka http://localhost:8888, kemudian buka `spark/analisis_kepuasan_pelanggan.ipynb` dan jalankan sel dari atas ke bawah secara berurutan (Shift+Enter). Notebook harus dijalankan di dalam container karena SparkSession memakai `spark.driver.host=spark-master`. Sel terakhir (`spark.stop()`) dijalankan setelah seluruh analisis selesai.

Notebook tersebut mencakup:
- Pemeriksaan environment dan koneksi layanan.
- Pembacaan dataset dari HDFS.
- Data cleaning dan preprocessing (penghapusan duplikat, pemeriksaan missing value dan nilai tidak wajar, konversi timestamp, kategorisasi sentimen).
- Analisis tren kepuasan pelanggan (bulanan, perubahan bulan ke bulan, tahunan).
- Analisis indikasi ketidakpuasan produk (termasuk rincian rating 1 dan 2).
- Analisis helpfulness ulasan (berdasarkan rating, sentimen, dan status pembelian).
- Visualisasi dengan Matplotlib.
- Penyimpanan hasil analisis dalam format Parquet pada HDFS.

SparkSession diatur dengan `spark.hadoop.dfs.replication=1` karena klaster hanya memiliki satu DataNode, serta `spark.sql.shuffle.partitions=8` agar sesuai dengan kapasitas klaster yang kecil.

### 7. Memverifikasi Hasil

```bash
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
docker compose exec namenode hdfs fsck /user/hadoop -blocks
```

Hasil yang diharapkan: 11 folder pada `/user/hadoop/output` dan `Status: HEALTHY` dengan `Under-replicated blocks: 0`.

### 8. Menghentikan Layanan

```bash
docker compose stop
```

Perintah ini menghentikan container tanpa menghapusnya. Perintah `docker compose down` menghapus container sehingga paket JupyterLab pada langkah 6 harus dipasang ulang.

## Hasil Pemrosesan

Hasil pemrosesan disimpan pada HDFS dengan struktur berikut:

```text
/user/hadoop/
├── raw/
│   └── Appliances.jsonl
├── processed/
│   └── appliances_cleaned/
└── output/
    ├── wordcount/                      (MapReduce)
    ├── monthly_satisfaction/
    ├── monthly_trend_change/
    ├── yearly_satisfaction/
    ├── product_dissatisfaction/
    ├── product_dissatisfaction_detail/
    ├── helpfulness_analysis/
    ├── rating_distribution/
    ├── helpful_by_sentiment/
    ├── helpful_sentiment_verified/
    └── purchase_status_distribution/
```

Dataset setelah cleaning menghasilkan 2.105.949 baris dan 13 kolom (22.656 baris duplikat, atau 1,06%, dihapus; duplikat didefinisikan sebagai baris yang identik pada seluruh kolom). Seluruh hasil analisis disimpan dalam format Parquet agar dapat dibaca kembali pada tahap pemrosesan selanjutnya.

### Ringkasan Temuan

- **Tren kepuasan:** rata-rata rating naik dari 3,88 (2009) menjadi 4,36 (2019), kemudian menurun menjadi 3,99 (2023). Persentase ulasan negatif turun dari 21,32% (2009) menjadi 12,67% (2019), lalu naik menjadi 21,46% (2023). Perubahan antarbulan umumnya kecil.
- **Ketidakpuasan produk:** terdapat 94.319 produk, dengan median 3 ulasan per produk; 3.510 produk memiliki minimal 100 ulasan. Produk dengan persentase ulasan negatif tertinggi adalah `B005KT4LK6` (94,64%, 106 dari 112 ulasan). Pada sepuluh produk teratas, 86,7% ulasan negatif berating 1.
- **Helpfulness:** ulasan negatif memperoleh rata-rata 1,66 helpful vote, lebih tinggi dibandingkan ulasan positif (0,77). Ulasan Unverified Purchase (4,16% dari seluruh ulasan) memperoleh rata-rata 3,04 helpful vote, dibandingkan 0,84 pada Verified Purchase.

Seluruh temuan bersifat deskriptif dan tidak menunjukkan hubungan sebab-akibat.

## Antarmuka Layanan

Selama layanan berjalan, beberapa antarmuka dapat diakses melalui browser:

| Layanan | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| JupyterLab | http://localhost:8888 |

## Pemecahan Masalah

| Masalah | Penyebab dan solusi |
|---|---|
| Spark Master menampilkan `Alive Workers: 0` | Worker belum terdaftar ulang setelah `spark-master` dibuat ulang. Jalankan `docker compose restart spark-worker`. |
| Job Spark berhenti dengan pesan `Initial job has not accepted any resources` | Biasanya penyebabnya sama seperti di atas, atau memori Docker kurang. Periksa Spark Master dan tutup aplikasi lain. |
| `http://localhost:8888` tidak dapat dibuka | Port `8888:8888` belum ada di `docker-compose.yml`, atau JupyterLab belum dijalankan (langkah 6). |
| Perintah `jupyter` tidak ditemukan | Paket belum terpasang, atau container dibuat ulang. Ulangi `pip install` pada langkah 6. |
| `Under-replicated blocks` lebih dari 0 | Jalankan `docker compose exec namenode hdfs dfs -setrep -w 1 /user/hadoop`. |

## Catatan

- Dataset tidak disertakan dalam repository.
- Hasil pemrosesan disimpan pada HDFS di lingkungan Docker.
- Jalur dan konfigurasi layanan mengikuti `docker-compose.yml` dan `config/hadoop.env`.
- Ulasan negatif didefinisikan sebagai rating 1-2. Peringkat produk hanya memakai produk dengan minimal 100 ulasan agar persentase tidak bias oleh produk dengan ulasan sedikit.
- Timestamp pada dataset dalam milidetik (UTC) sehingga pengelompokan bulan mengikuti zona waktu tersebut.
- Hasil WordCount masih memuat token artefak, misalnya `br` (sisa tag HTML) dan `t` (potongan kontraksi seperti `don't`), karena mapper tidak membersihkan teks tersebut.

## Tim

**Kelompok 1 - Kelas 2023C**

- Naza Sulthoniyah Wahda (23031554026)
- Aghasi Yanda Wafa Azizah (23031554039)
- Salsabilla Indah Rahmawati (23031554193)
- Saira Nashwa Ramadhani (23031554237)
