# Analisis Kepuasan Pelanggan dan Indikasi Permasalahan Produk Appliances Berdasarkan Amazon Reviews Menggunakan Hadoop dan Apache Spark

## Deskripsi Proyek

Proyek ini merupakan implementasi Big Data untuk menganalisis kepuasan pelanggan dan mengidentifikasi indikasi permasalahan produk pada kategori Appliances berdasarkan dataset Amazon Reviews.

Pemrosesan data dilakukan menggunakan Hadoop dan Apache Spark dalam lingkungan Docker. Hadoop HDFS digunakan sebagai distributed storage, Hadoop MapReduce untuk pemrosesan WordCount, serta Apache Spark untuk data cleaning, preprocessing, analisis, dan penyimpanan hasil dalam format Parquet dan CSV.

## Tujuan Analisis

Proyek ini memiliki tiga fokus analisis utama:

1. **Tren Kepuasan Pelanggan**

   Menganalisis jumlah ulasan, rata-rata rating, serta persentase sentimen positif, netral, dan negatif per bulan dan per tahun, termasuk perubahan dari bulan ke bulan menggunakan fungsi jendela `LAG`.

2. **Indikasi Ketidakpuasan Produk**

   Menghitung jumlah ulasan per produk (`parent_asin`), jumlah ulasan rating 1 dan rating 2, persentase ulasan negatif, serta 10 produk dengan proporsi ulasan negatif tertinggi. Analisis produk menggunakan batas minimal 100 ulasan per produk.

3. **Helpfulness Ulasan**

   Menganalisis rata-rata rating berdasarkan status verified purchase, helpful vote berdasarkan rating, perbandingan helpful vote berdasarkan sentimen, serta distribusi ulasan berdasarkan status pembelian.

Selain itu, Hadoop MapReduce digunakan untuk menghitung frekuensi kata pada teks ulasan menggunakan pendekatan WordCount melalui Hadoop Streaming.

Kategori sentimen ditentukan berdasarkan rating:
- **Positive:** rating 4–5.
- **Neutral:** rating 3.
- **Negative:** rating 1–2.

## Teknologi yang Digunakan

- Docker dan Docker Compose
- Apache Hadoop 3.4.2 (HDFS, YARN, MapReduce)
- Apache Spark 3.5.9 (mode standalone)
- PySpark dan Spark SQL
- Python 3
- JupyterLab
- Matplotlib dan pandas
- Apache Parquet

## Dataset

Dataset yang digunakan adalah **Amazon Reviews 2023 – Appliances Category**.

Sumber dataset: https://amazon-reviews-2023.github.io/

Informasi dataset:

| Informasi | Keterangan |
|---|---|
| Nama dataset | Amazon Reviews 2023 |
| Kategori | Appliances |
| Jumlah data awal | 2.128.605 ulasan |
| Ukuran file hasil ekstraksi | 929.451.412 byte (sekitar 886 MiB) |
| Format | JSON Lines (`.jsonl`) |
| Jumlah atribut | 10 kolom |

Atribut dataset meliputi `asin`, `helpful_vote`, `images`, `parent_asin`, `rating`, `text`, `timestamp`, `title`, `user_id`, dan `verified_purchase`.

Dataset tidak disertakan dalam repository karena ukuran file yang besar. Pengguna perlu mengunduh file ulasan kategori Appliances (`Appliances.jsonl.gz`) dari sumber dataset, kemudian meletakkannya pada folder `data/` dan mengekstraknya menjadi `Appliances.jsonl`.

Dataset ini tidak memiliki lisensi penggunaan khusus yang ditetapkan oleh pengelolanya. Pengguna bertanggung jawab untuk memperhatikan ketentuan penggunaan dan pedoman etika yang berlaku.

## Struktur Proyek

```text
uas-analisis-big-data-kelompok-1-2023c/
├── config/
│   └── hadoop.env
├── data/
│   └── Appliances.jsonl
├── docs/
│   ├── Command Prompt - pt1.txt
│   ├── Command Prompt - pt2.txt
│   └── Command Prompt - pt3.txt
├── jobs/
│   ├── arsip-run-cmd/
│   ├── mapreduce/
│   │   ├── mapper.py
│   │   └── reducer.py
│   └── spark/
│       ├── .ipynb_checkpoints/
│       ├── analisis_kepuasan_pelanggan.ipynb
│       ├── analisis_kepuasan_pelanggan.py
│       ├── inspect_data.py
│       └── quality_check.py
├── docker-compose.yml
├── .gitignore
└── README.md
```

Notebook utama analisis adalah `jobs/spark/analisis_kepuasan_pelanggan.ipynb`, sedangkan script Python untuk menjalankan analisis secara langsung menggunakan `spark-submit` adalah `jobs/spark/analisis_kepuasan_pelanggan.py`.

Folder `docs/` berisi catatan perintah terminal yang digunakan selama pengerjaan, sedangkan folder `jobs/arsip-run-cmd/` berisi arsip perintah dan pemeriksaan kualitas data.

## Arsitektur Sistem

Layanan yang dijalankan menggunakan Docker Compose terdiri dari enam container:

| Layanan | Fungsi |
|---|---|
| NameNode | Mengelola metadata HDFS |
| DataNode | Menyimpan data pada HDFS |
| ResourceManager | Mengelola resource YARN |
| NodeManager | Menjalankan container aplikasi YARN, termasuk MapReduce |
| Spark Master | Mengelola aplikasi Spark. JupyterLab juga dijalankan di dalam container ini |
| Spark Worker | Menjalankan tugas pemrosesan Spark |

Hadoop dan Spark digunakan melalui dua jalur pemrosesan yang berbeda:

- **Hadoop MapReduce:** menjalankan WordCount menggunakan Hadoop Streaming melalui YARN.
- **Apache Spark:** menjalankan data cleaning, preprocessing, analisis menggunakan DataFrame API dan Spark SQL, serta menyimpan hasil analisis ke HDFS.

## Cara Menjalankan Proyek

### 1. Persiapan

Pastikan perangkat telah memiliki:

- Docker Desktop dengan WSL2 backend.
- Git.
- RAM yang memadai. Pada lingkungan pengujian, alokasi sekitar 6 GB untuk Docker digunakan dengan menutup aplikasi lain yang berat selama pemrosesan.

Unduh repository:

```bash
git clone https://github.com/nazazien/uas-analisis-big-data-kelompok-1-2023c.git
cd uas-analisis-big-data-kelompok-1-2023c
```

### 2. Menyiapkan Dataset

Unduh file ulasan kategori Appliances (`Appliances.jsonl.gz`) dari sumber dataset.

Letakkan file tersebut pada folder `data/`, kemudian ekstrak menjadi `data/Appliances.jsonl`.

Ekstraksi dapat dilakukan menggunakan perintah berikut setelah layanan Docker berjalan:

```bash
docker compose exec namenode gunzip -k /data/Appliances.jsonl.gz
```

Alternatifnya, ekstraksi dapat dilakukan menggunakan aplikasi di komputer, misalnya 7-Zip.

Ukuran file hasil ekstraksi yang digunakan dalam pengujian adalah 929.451.412 byte.

### 3. Menjalankan Layanan

Buka terminal pada direktori utama repository, kemudian jalankan:

```bash
docker compose up -d
```

Periksa status seluruh layanan:

```bash
docker compose ps
```

Pastikan container berjalan dengan status `Up`.

Periksa HDFS NameNode melalui:

http://localhost:9870

Pastikan terdapat 1 Live Node.

Periksa Spark Master melalui:

http://localhost:8080

Pastikan terdapat 1 Alive Worker. Jika jumlah worker masih 0, jalankan:

```bash
docker compose restart spark-worker
```

### 4. Memasukkan Dataset ke HDFS

Buat direktori penyimpanan dataset:

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
```

Masukkan dataset ke HDFS:

```bash
docker compose exec namenode hdfs dfs -put /data/Appliances.jsonl /user/hadoop/raw/
```

Verifikasi dataset:

```bash
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

Dataset akan tersimpan pada:

```text
/user/hadoop/raw/Appliances.jsonl
```

### 5. Menjalankan MapReduce (WordCount)

Pastikan ResourceManager dan NodeManager berjalan sebelum menjalankan Hadoop Streaming.

Jalankan perintah berikut:

```bash
docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -files /opt/jobs/mapreduce/mapper.py,/opt/jobs/mapreduce/reducer.py -mapper "python mapper.py" -reducer "python reducer.py" -input /user/hadoop/raw/Appliances.jsonl -output /user/hadoop/output/wordcount
```

Proses ini menghitung frekuensi kata dari teks ulasan menggunakan file `mapper.py` dan `reducer.py`.

Pada pengujian, proses WordCount berhasil diselesaikan dalam waktu sekitar 2 menit 20 detik.

Lihat sepuluh baris pertama hasil pemrosesan:

```bash
docker compose exec namenode hdfs dfs -cat /user/hadoop/output/wordcount/part-00000 | head -n 10
```

Hasil WordCount tersimpan dalam format teks pada:

```text
/user/hadoop/output/wordcount/
```

Untuk menghemat penggunaan RAM sebelum menjalankan Spark dalam mode standalone, layanan YARN dapat dihentikan:

```bash
docker compose stop resourcemanager nodemanager
```

Langkah ini bersifat opsional dan dilakukan setelah proses MapReduce selesai.

### 6. Menjalankan Analisis Spark

Analisis Spark dapat dijalankan menggunakan dua cara, yaitu melalui JupyterLab atau `spark-submit`.

#### A. Menggunakan JupyterLab

Pastikan layanan `spark-master` memetakan port `8888:8888` pada `docker-compose.yml`.

Jika konfigurasi port baru saja ditambahkan, jalankan:

```bash
docker compose up -d spark-master
docker compose restart spark-worker
```

Pasang JupyterLab dan kebutuhan visualisasi di dalam container `spark-master`:

```bash
docker compose exec -u root spark-master pip install --no-cache-dir jupyterlab matplotlib pandas pyarrow
```

Jika muncul pesan `externally-managed-environment`, tambahkan `--break-system-packages` pada akhir perintah.

Jalankan JupyterLab:

```bash
docker compose exec -u root spark-master jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --IdentityProvider.token="" --notebook-dir=/opt/jobs
```

Terminal harus tetap aktif selama JupyterLab digunakan.

Buka alamat berikut melalui browser:

http://localhost:8888

Kemudian buka notebook:

```text
spark/analisis_kepuasan_pelanggan.ipynb
```

Jalankan setiap sel dari atas ke bawah secara berurutan menggunakan `Shift + Enter`.

Notebook dijalankan di dalam container karena konfigurasi SparkSession menggunakan `spark.driver.host=spark-master`.

Setelah seluruh analisis selesai, jalankan sel terakhir yang berisi `spark.stop()` untuk menghentikan SparkSession.

#### B. Menggunakan spark-submit

Selain melalui JupyterLab, analisis dapat dijalankan langsung menggunakan script Python:

```text
jobs/spark/analisis_kepuasan_pelanggan.py
```

Pastikan layanan Spark Master dan Spark Worker berjalan serta dataset telah tersedia di HDFS.

Jika sebelumnya ResourceManager dan NodeManager dihentikan setelah proses MapReduce, keduanya tidak perlu dijalankan kembali karena Spark menggunakan mode standalone.

Jalankan script menggunakan perintah berikut:

```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/jobs/spark/analisis_kepuasan_pelanggan.py
```

Script tersebut akan menjalankan tahapan:

1. Inisialisasi SparkSession dan koneksi ke Spark Master.
2. Membaca dataset mentah dari HDFS.
3. Melakukan data cleaning dan preprocessing.
4. Menyimpan dataset hasil cleaning dalam format Parquet.
5. Melakukan analisis tren kepuasan pelanggan.
6. Melakukan analisis indikasi ketidakpuasan produk.
7. Melakukan analisis helpfulness ulasan.
8. Menyimpan sepuluh hasil analisis dalam format Parquet.
9. Mengekspor sepuluh hasil analisis dalam format CSV.
10. Menghentikan SparkSession setelah seluruh proses selesai.

Konfigurasi SparkSession pada script meliputi:

- `spark.master`: `spark://spark-master:7077`
- `spark.driver.host`: `spark-master`
- `spark.hadoop.fs.defaultFS`: `hdfs://namenode:8020`
- `spark.hadoop.dfs.replication`: `1`
- `spark.sql.shuffle.partitions`: `8`

Konfigurasi replikasi disesuaikan dengan kondisi cluster yang menggunakan satu DataNode, sedangkan jumlah shuffle partitions disesuaikan dengan kapasitas worker yang terbatas.

**Catatan:** JupyterLab dan `spark-submit` merupakan dua alternatif untuk menjalankan analisis yang sama. Keduanya tidak perlu dijalankan bersamaan. Jika menggunakan `spark-submit`, JupyterLab tidak perlu dijalankan.

### 7. Memverifikasi Hasil

Periksa direktori keluaran pada HDFS:

```bash
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
```

Periksa kondisi HDFS:

```bash
docker compose exec namenode hdfs fsck /user/hadoop -blocks
```

Hasil yang diharapkan adalah status HDFS `HEALTHY` dengan `Under-replicated blocks: 0`.

Direktori keluaran utama terdiri dari satu hasil WordCount, sepuluh hasil analisis Spark, serta satu direktori ekspor CSV.

### 8. Menghentikan Layanan

Untuk menghentikan seluruh container tanpa menghapusnya:

```bash
docker compose stop
```

Perintah tersebut menghentikan container tetapi tetap mempertahankan container dan data pada volume.

Perintah `docker compose down` dapat digunakan untuk menghapus container. Namun, jika container `spark-master` dibuat ulang, paket JupyterLab yang dipasang secara manual perlu dipasang kembali.

## Hasil Pemrosesan

Hasil pemrosesan disimpan pada HDFS dengan struktur berikut:

```text
/user/hadoop/
├── raw/
│   └── Appliances.jsonl
├── processed/
│   └── appliances_cleaned/
└── output/
    ├── wordcount/                       (MapReduce - teks)
    ├── monthly_satisfaction/            (Parquet)
    ├── monthly_trend_change/             (Parquet)
    ├── yearly_satisfaction/              (Parquet)
    ├── product_dissatisfaction/          (Parquet)
    ├── product_dissatisfaction_detail/   (Parquet)
    ├── helpfulness_analysis/             (Parquet)
    ├── rating_distribution/              (Parquet)
    ├── helpful_by_sentiment/              (Parquet)
    ├── helpful_sentiment_verified/        (Parquet)
    ├── purchase_status_distribution/      (Parquet)
    └── csv/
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

Dataset setelah cleaning menghasilkan 2.105.949 baris dan 13 kolom. Sebanyak 22.656 baris duplikat atau sekitar 1,06% dihapus. Duplikat didefinisikan sebagai baris yang identik pada seluruh kolom.

Dataset hasil cleaning disimpan dalam format Parquet pada:

```text
/user/hadoop/processed/appliances_cleaned/
```

Sepuluh hasil analisis Spark disimpan dalam format Parquet pada direktori `/user/hadoop/output/`. Hasil analisis yang sama juga diekspor dalam format CSV pada direktori `/user/hadoop/output/csv/`.

Sementara itu, hasil WordCount dari Hadoop MapReduce disimpan secara terpisah dalam format teks pada direktori `/user/hadoop/output/wordcount/`.

### Ringkasan Temuan

- **Tren kepuasan:** rata-rata rating meningkat dari 3,88 pada 2009 menjadi 4,36 pada 2019, kemudian menurun menjadi 3,99 pada 2023. Persentase ulasan negatif turun dari 21,32% pada 2009 menjadi 12,67% pada 2019, lalu meningkat menjadi 21,46% pada 2023.
- **Ketidakpuasan produk:** terdapat 94.319 produk unik dengan median 3 ulasan per produk. Sebanyak 3.510 produk memiliki minimal 100 ulasan. Produk dengan proporsi ulasan negatif tertinggi adalah `B005KT4LK6`, yaitu 94,64% atau 106 dari 112 ulasan. Pada sepuluh produk teratas, 86,7% ulasan negatif memiliki rating 1.
- **Helpfulness:** ulasan negatif memperoleh rata-rata 1,66 helpful vote, lebih tinggi dibandingkan ulasan positif sebesar 0,77. Ulasan Unverified Purchase yang mencakup 4,16% dari seluruh ulasan memperoleh rata-rata 3,04 helpful vote, sedangkan Verified Purchase memperoleh rata-rata 0,84.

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

| Masalah | Penyebab dan Solusi |
|---|---|
| Spark Master menampilkan `Alive Workers: 0` | Worker belum terdaftar setelah Spark Master dibuat ulang. Jalankan `docker compose restart spark-worker`. |
| Job Spark berhenti dengan pesan `Initial job has not accepted any resources` | Periksa status Spark Worker dan kapasitas memori Docker. Tutup aplikasi lain yang menggunakan banyak memori. |
| `http://localhost:8888` tidak dapat dibuka | Pastikan port `8888:8888` telah dipetakan pada `docker-compose.yml` dan JupyterLab sedang berjalan. |
| Perintah `jupyter` tidak ditemukan | Paket JupyterLab belum terpasang atau container dibuat ulang. Ulangi instalasi paket pada langkah 6A. |
| `Under-replicated blocks` lebih dari 0 | Pastikan konfigurasi replikasi sesuai dengan jumlah DataNode. Pada cluster satu DataNode, replikasi dapat disesuaikan menggunakan `hdfs dfs -setrep -w 1` pada direktori yang bermasalah. |
| Hadoop Streaming gagal karena perintah `python3` tidak ditemukan | Periksa versi Python yang tersedia di container Hadoop. Pada pengujian, job berhasil dijalankan dengan menggunakan perintah `python` pada mapper dan reducer. |
| DataNode gagal terhubung ke NameNode dengan pesan `Incompatible clusterIDs` | Periksa kesesuaian Cluster ID pada metadata penyimpanan NameNode dan DataNode sebelum menjalankan ulang layanan. |

## Catatan

- Dataset mentah tidak disertakan dalam repository karena ukuran file yang besar.
- Hasil pemrosesan disimpan pada HDFS di lingkungan Docker.
- Jalur dan konfigurasi layanan mengikuti `docker-compose.yml` dan `config/hadoop.env`.
- Ulasan negatif didefinisikan sebagai rating 1–2.
- Analisis peringkat produk hanya menggunakan produk dengan minimal 100 ulasan untuk mengurangi pengaruh produk yang memiliki jumlah ulasan sangat sedikit.
- Sentimen ditentukan berdasarkan rating, bukan melalui klasifikasi teks ulasan.
- Penghapusan duplikat dilakukan berdasarkan kesamaan seluruh kolom.
- Hasil WordCount masih dapat memuat token artefak HTML seperti `br` dan potongan kontraksi seperti `t`, karena mapper belum melakukan pembersihan teks secara khusus.
- Implementasi menggunakan pemrosesan batch. Kafka dan Cassandra tidak digunakan dalam proyek ini.

## Tim

**Kelompok 1 – Kelas 2023C**

- Naza Sulthoniyah Wahda (23031554026)
- Aghasi Yanda Wafa Azizah (23031554039)
- Salsabilla Indah Rahmawati (23031554193)
- Saira Nashwa Ramadhani (23031554237)