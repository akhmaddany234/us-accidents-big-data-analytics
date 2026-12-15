# UAS Analisis Big Data

## Nama Anggota Kelompok
Kristian Bintang	: 23031554004 

Akhmad Dany		: 23031554234 

Moh Annas Shobari	: 23031554241 

Rizki Wahyu Widodo	: 23031554242

## Analisis Data Kecelakaan Lalu Lintas Menggunakan Hadoop dan Apache Spark

## 1. Deskripsi Proyek

Proyek ini merupakan implementasi pemrosesan dan analisis Big Data menggunakan dataset kecelakaan lalu lintas di Amerika Serikat, yaitu US Accidents Dataset.

Proses pengolahan data dilakukan menggunakan Hadoop untuk penyimpanan terdistribusi melalui Hadoop Distributed File System (HDFS) dan pemrosesan MapReduce. Selanjutnya, Apache Spark digunakan untuk melakukan data cleaning, analisis bisnis, dan visualisasi data.

Seluruh komponen sistem dikonfigurasi menggunakan Docker Compose agar lingkungan proyek dapat dijalankan kembali pada komputer lain tanpa harus menginstal Hadoop, Spark, dan Jupyter secara manual pada sistem operasi.

### 1.1 Tujuan Proyek

1. Mengimplementasikan penyimpanan data menggunakan Hadoop HDFS.
2. Melakukan pemrosesan data menggunakan Hadoop MapReduce.
3. Melakukan data cleaning menggunakan Apache Spark.
4. Melakukan analisis bisnis menggunakan Spark DataFrame API dan Spark SQL.
5. Menghasilkan visualisasi dan insight berdasarkan hasil analisis data.

### 1.2 Teknologi yang Digunakan

| Teknologi | Versi / Keterangan |
|---|---|
| Docker Desktop | Containerization |
| Docker Compose | Orkestrasi container |
| Hadoop | 3.4.3 |
| Apache Spark | 3.5.9 |
| Python | 3 |
| JupyterLab | Notebook interaktif |
| PySpark | Pemrosesan data dengan Spark |
| Pandas | Pengolahan hasil agregasi |
| Matplotlib | Visualisasi data |

## 2. Persyaratan Sistem

Sebelum menjalankan proyek, pastikan komputer telah memenuhi persyaratan berikut.

### 2.1 Perangkat Keras

Spesifikasi yang disarankan:

- Processor minimal 4 core.
- RAM minimal 8 GB, disarankan 16 GB.
- Ruang penyimpanan kosong minimal 15 GB, disarankan lebih besar.
- Koneksi internet untuk mengunduh Docker image dan dataset.

Kebutuhan sumber daya dapat berbeda tergantung ukuran dataset dan konfigurasi container.

### 2.2 Perangkat Lunak

Perangkat lunak yang diperlukan:

1. Docker Desktop.
2. WSL 2 untuk pengguna Windows.
3. Browser seperti Google Chrome atau Microsoft Edge.
4. Git (opsional, jika proyek diunduh melalui GitHub).

Tidak diperlukan instalasi Hadoop, Apache Spark, Java, atau Python secara terpisah pada komputer host karena komponen tersebut dijalankan melalui container Docker.

## 3. Instalasi Perangkat Lunak

### 3.1 Instalasi WSL 2 (Windows)

Bagi pengguna Windows, pastikan WSL 2 telah tersedia.

Buka PowerShell sebagai Administrator, kemudian jalankan:

```powershell
wsl --install
```

Setelah instalasi selesai, lakukan restart komputer jika diminta.

Periksa versi WSL:

```powershell
wsl --version
```

### 3.2 Instalasi Docker Desktop

1. Unduh Docker Desktop melalui situs resmi:

   https://www.docker.com/products/docker-desktop/

2. Jalankan installer Docker Desktop.
3. Pastikan opsi penggunaan WSL 2 backend diaktifkan.
4. Selesaikan proses instalasi.
5. Buka Docker Desktop dan tunggu sampai Docker Engine berjalan.

### 3.3 Verifikasi Instalasi Docker

Buka PowerShell dan jalankan:

```powershell
docker --version
```

```powershell
docker compose version
```

Kemudian periksa Docker Engine:

```powershell
docker version
```

Pastikan informasi Docker Client dan Docker Server berhasil ditampilkan.

## 4. Persiapan Proyek

### 4.1 Mengunduh atau Menyalin Repository

Unduh repository proyek atau salin folder proyek ke komputer.

Jika menggunakan Git:

```powershell
git clone <URL_REPOSITORY>
```

Masuk ke direktori proyek:

```powershell
cd us-accidents-big-data-analytics
```

Jika proyek diperoleh dalam bentuk ZIP, ekstrak terlebih dahulu, kemudian buka folder utamanya melalui PowerShell.

### 4.2 Struktur Direktori

Struktur direktori proyek:

```text
us-accidents-big-data-analytics/
│
├── config/
│   ├── capacity-scheduler.xml
│   ├── core-site.xml
│   ├── hdfs-site.xml
│   ├── mapred-site.xml
│   └── yarn-site.xml
│
├── data/
│
├── docs/
│   └── Laporan.docx
├── jobs/
│   └── mapreduce/
│       ├── mapper.py
│       └── reducer.py
│
├── notebooks/
│   ├── 01_data_cleaning.ipynb
│   ├── 02_analisis_bisnis.ipynb
│
│
├── output/
│
├── docker-compose.yml
├── Dockerfile.jupyter
├── requirements.txt
└── README.md
```

### 4.3 Menyiapkan Dataset

Dataset yang digunakan adalah:

**US Accidents (March 2023)**

Dataset dapat diunduh melalui Kaggle:

https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents

Setelah mengunduh dataset:

1. Ekstrak file dataset jika masih berbentuk ZIP.
2. Ambil file `US_Accidents_March23.csv`.
3. Letakkan file tersebut ke dalam direktori `data/`.

Pastikan lokasi file menjadi:

```text
us-accidents-big-data-analytics/data/US_Accidents_March23.csv
```

Dataset harus tersedia sebelum proses inisialisasi HDFS dilakukan.

## 5. Menjalankan Lingkungan Docker

### 5.1 Masuk ke Direktori Proyek

Buka PowerShell dan masuk ke direktori utama:

```powershell
cd "lokasi-folder/us-accidents-big-data-analytics"
```

### 5.2 Build dan Menjalankan Seluruh Container

Jalankan:

```powershell
docker compose up -d --build
```

Perintah tersebut digunakan untuk membangun image yang diperlukan dan menjalankan seluruh layanan berdasarkan konfigurasi `docker-compose.yml`.

Pada proses pertama, Docker akan mengunduh image yang belum tersedia dan membangun image Jupyter sesuai Dockerfile.

Tunggu sampai seluruh container selesai diinisialisasi.

### 5.3 Memeriksa Status Container

Jalankan:

```powershell
docker compose ps -a
```

Komponen yang dijalankan meliputi:

| Container | Fungsi |
|---|---|
| namenode | Pengelolaan metadata HDFS |
| datanode | Penyimpanan blok data HDFS |
| resourcemanager | Pengelolaan resource YARN |
| nodemanager | Eksekusi aplikasi YARN |
| spark-master | Pengelolaan cluster Spark |
| spark-worker | Pemrosesan data Spark |
| jupyter | Lingkungan notebook |

Pastikan seluruh layanan berjalan dengan status yang sesuai.

## 6. Inisialisasi Hadoop HDFS

Bagian ini menjelaskan proses penyimpanan dataset mentah ke dalam HDFS.

### 6.1 Membuat Direktori HDFS

Buat direktori untuk menyimpan dataset mentah, data hasil cleaning, dan hasil analisis:

```powershell
docker exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
```

```powershell
docker exec namenode hdfs dfs -mkdir -p /user/hadoop/clean
```

```powershell
docker exec namenode hdfs dfs -mkdir -p /user/hadoop/output
```

### 6.2 Memasukkan Dataset ke HDFS

Masukkan dataset dari folder lokal yang telah di-mount ke container NameNode:

```powershell
docker exec namenode hdfs dfs -put -f /data/US_Accidents_March23.csv /user/hadoop/raw/
```

Perintah tersebut menyalin dataset ke direktori HDFS.

Opsi `-f` digunakan untuk mengganti file dengan nama yang sama apabila sudah tersedia.

### 6.3 Memastikan Dataset Berhasil Diunggah

Periksa isi direktori raw:

```powershell
docker exec namenode hdfs dfs -ls /user/hadoop/raw/
```

Periksa ukuran file:

```powershell
docker exec namenode hdfs dfs -du -h /user/hadoop/raw/US_Accidents_March23.csv
```

Jika file muncul dan ukuran sesuai, dataset telah tersedia di HDFS.

## 7. Eksekusi Hadoop MapReduce

MapReduce digunakan untuk menghitung jumlah kecelakaan berdasarkan tingkat Severity.

### 7.1 Persiapan Script

Script MapReduce tersedia di:

```text
jobs/mapreduce/
├── mapper.py
└── reducer.py
```

Mapper bertugas membaca setiap baris dataset dan menghasilkan pasangan key-value berdasarkan kategori Severity.

Reducer bertugas menggabungkan dan menghitung jumlah setiap kategori Severity.

### 7.2 Menjalankan MapReduce

Jalankan job Hadoop Streaming menggunakan mapper dan reducer yang telah disediakan.

```powershell
docker compose exec resourcemanager bash -c "hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar -D mapreduce.job.name=US_Accidents_Severity_Count -D mapreduce.job.reduces=1 -files /jobs/mapreduce/mapper.py,/jobs/mapreduce/reducer.py -input /user/hadoop/raw/US_Accidents_March23.csv -output /user/hadoop/output/mapreduce_severity -mapper 'python3 mapper.py' -reducer 'python3 reducer.py' -combiner 'python3 reducer.py'"
```

Hasil pemrosesan disimpan di:

```text
/user/hadoop/output/
```

### 7.3 Memeriksa Hasil MapReduce

Periksa hasil:

```powershell
docker exec namenode hdfs dfs -ls /user/hadoop/output/mapreduce_severity
```

Tampilkan hasil perhitungan:

```powershell
docker exec namenode hdfs dfs -cat /user/hadoop/output/mapreduce_severity/part-00000
```

### 7.4 Menyimpan hasil MapReducer ke lokal format csv

```powershell
docker exec namenode hdfs dfs -get /user/hadoop/output/mr_severity_count/part-00000 /output/mr_severity_count.csv
```

## 8. Menjalankan Apache Spark dan JupyterLab

### 8.1 Memastikan Layanan Spark Berjalan

Periksa container:

```powershell
docker compose ps -a
```

Pastikan `spark-master`, `spark-worker`, dan `jupyter` berjalan.

### 8.2 Mengakses JupyterLab

Buka browser dan akses:

http://localhost:8888/lab

JupyterLab digunakan sebagai lingkungan untuk menjalankan notebook pemrosesan dan analisis data.

### 8.3 Membuka Notebook

Pada JupyterLab:

1. Buka folder `notebooks`.
2. Pilih notebook yang akan dijalankan.
3. Pastikan kernel menggunakan `Python 3 (ipykernel)` dari container Jupyter.

Tidak perlu mengaktifkan virtual environment Python lokal karena seluruh dependensi notebook telah disediakan melalui lingkungan Docker.

## 9. Tahapan Pemrosesan dan Analisis Data

### 9.1 Notebook 1 — Data Cleaning

File:

```text
notebooks/01_data_cleaning.ipynb
```

Tujuan:

Melakukan pemeriksaan dan pembersihan dataset sebelum digunakan untuk analisis.

Tahapan:

1. Inisialisasi SparkSession.
2. Membaca dataset CSV dari HDFS.
3. Memeriksa struktur dan tipe data.
4. Memeriksa missing values.
5. Memeriksa data duplikat.
6. Melakukan penanganan missing values.
7. Melakukan transformasi tipe data.
8. Melakukan feature engineering.
9. Menyimpan hasil cleaning ke HDFS dalam format Parquet.

Lokasi data hasil cleaning:

```text
/user/hadoop/clean/
```

Jalankan seluruh cell secara berurutan dan pastikan proses penyimpanan Parquet berhasil.

### 9.2 Notebook 2 — Analisis Bisnis

File:

```text
notebooks/02_analisis_bisnis.ipynb
```

Tujuan:

Melakukan analisis terhadap data kecelakaan yang telah dibersihkan menggunakan Apache Spark.

Tahapan:

1. Membaca data hasil cleaning dalam format Parquet dari HDFS.
2. Melakukan analisis menggunakan Spark DataFrame API.
3. Melakukan analisis menggunakan Spark SQL.
4. Menjalankan minimal tiga analisis bisnis.
5. Menyimpan hasil agregasi ke HDFS dalam format Parquet.
6. Menginterpretasikan hasil analisis.

Analisis bisnis dilakukan berdasarkan atribut yang tersedia pada dataset dan tujuan penelitian proyek.

### 9.3 Notebook 3 — Visualisasi Data

File:

```text
notebooks/03_visualisasi.ipynb
```

Tujuan:

Menyajikan hasil analisis dalam bentuk grafik agar pola dan informasi penting lebih mudah dipahami.

Tahapan:

1. Membaca hasil agregasi dari HDFS.
2. Mengambil data agregat yang diperlukan ke Pandas.
3. Membuat visualisasi menggunakan Matplotlib.
4. Menyimpan grafik ke direktori output.
5. Memberikan interpretasi terhadap setiap visualisasi.

Visualisasi dapat mencakup distribusi kecelakaan, pola waktu kejadian, tingkat Severity, dan hasil analisis bisnis lainnya sesuai hasil pengolahan data.

Hasil visualisasi disimpan di:

```text
output/visualisasi/
```

Catatan: Hindari mengumpulkan seluruh dataset mentah ke Pandas. Gunakan hasil agregasi Spark agar penggunaan memori tetap terkendali.

## 10. Alamat Layanan

Layanan dapat diakses melalui browser menggunakan alamat berikut:

| Layanan | URL |
|---|---|
| JupyterLab | http://localhost:8888/lab |
| Hadoop NameNode UI | http://localhost:9870 |
| Hadoop YARN ResourceManager UI | http://localhost:8088 |
| Spark Master UI | http://localhost:8080 |
| Spark Worker UI | http://localhost:8081 |

## 11. Menghentikan dan Menjalankan Ulang Proyek

### 11.1 Menghentikan Container

Setelah pekerjaan selesai, hentikan seluruh container menggunakan:

```powershell
docker compose stop
```

Perintah ini menghentikan layanan tanpa menghapus container dan volume penyimpanan.

### 11.2 Menjalankan Kembali Proyek

Untuk menjalankan kembali container yang sudah dibuat:

```powershell
docker compose start
```

Periksa status layanan:

```powershell
docker compose ps -a
```

Setelah seluruh layanan aktif, buka kembali JupyterLab:

http://localhost:8888/lab

### 11.3 Menjaga Data HDFS

Data HDFS disimpan menggunakan Docker named volumes.

Hindari perintah berikut:

```powershell
docker compose down -v
```

Perintah tersebut dapat menghapus volume penyimpanan yang berisi metadata dan blok data HDFS.

## 12. Troubleshooting

### 12.1 Docker Engine Tidak Dapat Diakses

Jika Docker Server tidak dapat diakses, pastikan Docker Desktop sudah aktif.

Jika diperlukan, jalankan:

```powershell
wsl --shutdown
```

Kemudian buka kembali Docker Desktop dan tunggu sampai Docker Engine berjalan.

### 12.2 Container Tidak Berjalan

Periksa status:

```powershell
docker compose ps -a
```

Periksa log layanan yang bermasalah:

```powershell
docker compose logs --tail 100
```

Untuk melihat log layanan tertentu:

```powershell
docker compose logs --tail 100 namenode
```

### 12.3 Dataset Tidak Ditemukan di HDFS

Periksa direktori:

```powershell
docker exec namenode hdfs dfs -ls -R /user/hadoop/
```

Pastikan dataset tersedia di `/user/hadoop/raw/`.

### 12.4 JupyterLab Tidak Dapat Dibuka

Periksa container Jupyter:

```powershell
docker compose ps jupyter
```

Jika belum berjalan, jalankan:

```powershell
docker compose start jupyter
```

Kemudian akses kembali:

http://localhost:8888/lab

### 12.5 Spark Tidak Dapat Terhubung ke HDFS

Pastikan Spark Master, Spark Worker, NameNode, DataNode, dan Jupyter berjalan.

Gunakan alamat internal Docker:

```text
spark://spark-master:7077
```

Untuk HDFS:

```text
hdfs://namenode:8020
```

---

## 13. Catatan Reproduksibilitas

Proyek menggunakan Docker Compose untuk menyatukan seluruh layanan Hadoop, Spark, dan Jupyter dalam satu lingkungan terintegrasi.

Agar proyek dapat dijalankan kembali pada komputer lain, pastikan:

1. File `docker-compose.yml` dan Dockerfile tersedia.
2. Seluruh konfigurasi Hadoop tersedia di direktori `config/`.
3. Script MapReduce dan notebook tersedia dalam repository.
4. Dataset telah disiapkan pada direktori `data/`.
5. Volume penyimpanan HDFS diinisialisasi dengan benar.

Perintah utama untuk membangun dan menjalankan lingkungan proyek:

```powershell
docker compose up -d --build
```

Setelah layanan aktif, proses inisialisasi dataset, eksekusi MapReduce, dan tahapan notebook mengikuti petunjuk pada dokumentasi ini.
