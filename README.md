# US Accidents Big Data Analytics

**Proyek UAS Analisis Big Data**  
Analisis data kecelakaan lalu lintas Amerika Serikat menggunakan Hadoop,
Apache Spark, Kafka, dan Cassandra.

## Anggota Kelompok

| Nama               |         NIM |
|:-------------------|------------:|
| Kristian Bintang   | 23031554004 |
| Akhmad Dany        | 23031554234 |
| Moh Annas Shobari  | 23031554241 |
| Rizki Wahyu Widodo | 23031554242 |


## 1. Deskripsi Proyek

Proyek ini mengimplementasikan alur Big Data menggunakan dataset **US
Accidents (March 2023)**. Hadoop HDFS digunakan sebagai penyimpanan
terdistribusi dan Hadoop MapReduce untuk pemrosesan terdistribusi.
Apache Spark digunakan untuk data cleaning, validasi kualitas data,
analisis bisnis menggunakan Spark DataFrame API dan Spark SQL, serta
visualisasi.

Komponen tambahan memperluas alur tersebut dengan Kafka sebagai message
broker, Spark Structured Streaming untuk pemrosesan event secara
micro-batch, serta Cassandra untuk menyimpan hasil agregasi streaming.

Seluruh layanan dijalankan menggunakan Docker Compose. Dokumentasi ini
menggunakan **satu file `docker-compose.yml` sebagai konfigurasi
utama**. File tersebut harus memuat seluruh service yang dibutuhkan,
termasuk Hadoop, Spark, Jupyter, Kafka, dan Cassandra.

### Tujuan

1.  Menyimpan dataset pada Hadoop Distributed File System (HDFS).
2.  Memproses data menggunakan Hadoop MapReduce.
3.  Membersihkan dan memvalidasi data menggunakan Apache Spark.
4.  Melakukan analisis bisnis menggunakan Spark DataFrame API dan Spark
    SQL.
5.  Menyajikan hasil analisis dalam bentuk visualisasi.
6.  Mengirim event kecelakaan ke Kafka.
7.  Memproses event menggunakan Spark Structured Streaming.
8.  Menyimpan agregasi streaming ke Cassandra dan snapshot ke HDFS.

## 2. Teknologi

| Teknologi                         | Versi / fungsi                            |
|:----------------------------------|:------------------------------------------|
| Docker Desktop dan Docker Compose | Containerization dan orkestrasi           |
| Hadoop                            | 3.4.3                                     |
| Apache Spark                      | 3.5.9                                     |
| Python                            | 3.10 pada image Jupyter yang digunakan    |
| JupyterLab                        | Notebook interaktif                       |
| PySpark / Spark SQL               | Pemrosesan dan analisis data              |
| Apache Kafka                      | 3.9.1                                     |
| Apache Cassandra                  | 5.0                                       |
| Pandas dan Matplotlib             | Pengolahan hasil agregasi dan visualisasi |

## 3. Persyaratan Sistem

### Perangkat lunak

- Docker Desktop dengan Docker Compose.
- WSL 2 untuk Windows.
- Git.
- Browser modern.

Hadoop, Spark, Java, Python, Kafka, dan Cassandra dijalankan di dalam
container. Instalasi terpisah pada Windows host tidak diperlukan untuk
menjalankan layanan proyek.

### Perangkat keras

Disarankan menggunakan komputer dengan prosesor minimal 4 core, RAM 16
GB, dan ruang kosong yang memadai untuk Docker image, dataset, volume
HDFS, serta hasil pemrosesan. Kebutuhan aktual bergantung pada
konfigurasi resource dan ukuran dataset.

## 4. Struktur Repository

Struktur berikut menggambarkan komponen utama proyek. Nama file atau
folder dapat disesuaikan dengan isi repository yang benar-benar
tersedia.

``` text
us-accidents-big-data-analytics/
├── config/
│   ├── capacity-scheduler.xml
│   ├── core-site.xml
│   ├── hdfs-site.xml
│   ├── mapred-site.xml
│   ├── yarn-site.xml
│   └── cassandra/
│       └── schema.cql
├── data/
│   └── US_Accidents_March23.csv
├── docs/
│   └── Laporan.docx
├── jobs/
│   ├── mapreduce/
│   │   ├── mapper.py
│   │   └── reducer.py
│   └── streaming/
│       ├── produce_events.sh
│       └── streaming.py
├── notebooks/
│   ├── 01_data_cleaning.ipynb
│   ├── 02_analisis_bisnis.ipynb
│   ├── 03_visualisasi.ipynb
│   └── visualisasi.ipynb
├── output/
├── docker-compose.yml
├── Dockerfile.jupyter
├── requirements.txt
├── .gitignore
└── README.md
```

**Catatan:** Jangan memasukkan dataset mentah berukuran besar,
checkpoint Spark, volume HDFS, atau output Parquet berukuran besar ke
Git. Simpan script, konfigurasi, notebook, dokumentasi, dan contoh
output kecil yang diperlukan untuk reproduksi.

## 5. Dataset

Dataset yang digunakan adalah **US Accidents (March 2023)** dari Kaggle:

<https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents>

Unduh dan ekstrak file `US_Accidents_March23.csv`, kemudian letakkan
pada:

``` text
data/US_Accidents_March23.csv
```

Dataset harus tersedia sebelum proses upload ke HDFS dijalankan.

## 6. Menjalankan Docker Compose

Buka PowerShell pada direktori repository:

``` powershell
cd "C:\lokasi\repository\us-accidents-big-data-analytics"
```

Pastikan Docker Desktop sudah aktif. Validasi konfigurasi Compose:

``` powershell
docker compose config --services
```

Daftar service yang diharapkan mencakup:

- `namenode`
- `datanode`
- `resourcemanager`
- `nodemanager`
- `spark-master`
- `spark-worker`
- `jupyter`
- `kafka`
- `cassandra`

Jika service Kafka atau Cassandra belum muncul, periksa dan gabungkan
definisinya ke `docker-compose.yml` sebelum mengikuti perintah
selanjutnya. Dokumentasi ini menggunakan satu konfigurasi Compose utama
agar perintah tidak perlu berganti-ganti file.

Build dan jalankan:

``` powershell
docker compose up -d --build
```

Periksa status:

``` powershell
docker compose ps -a
```

Periksa log jika ada service yang gagal:

``` powershell
docker compose logs --tail 100 kafka
docker compose logs --tail 100 cassandra
docker compose logs --tail 100 spark-worker
```

### Alamat dashboard

| Layanan              | URL                                                 |
|:---------------------|:----------------------------------------------------|
| JupyterLab           | <http://localhost:8888/lab>                         |
| Hadoop NameNode      | <http://localhost:9870>                             |
| YARN ResourceManager | <http://localhost:8088>                             |
| Spark Master         | <http://localhost:8080>                             |
| Spark Worker         | <http://localhost:8081>                             |
| Spark application UI | Port driver yang ditampilkan saat aplikasi berjalan |

## 7. Hadoop HDFS dan MapReduce

### 7.1 Membuat direktori HDFS

``` powershell
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/clean
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/output
```

### 7.2 Upload dataset

Pastikan direktori lokal `data/` di-mount ke container pada `/data`,
sesuai konfigurasi Compose. Kemudian:

``` powershell
docker compose exec namenode hdfs dfs -put -f /data/US_Accidents_March23.csv /user/hadoop/raw/
```

Verifikasi:

``` powershell
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw/
docker compose exec namenode hdfs dfs -du -h /user/hadoop/raw/US_Accidents_March23.csv
```

### 7.3 Menjalankan Hadoop Streaming MapReduce

Script mapper dan reducer berada di `jobs/mapreduce/`. Jalankan job
berikut apabila output MapReduce belum tersedia. Jika direktori output
sudah ada, hapus direktori output lama terlebih dahulu atau gunakan nama
output baru.

``` powershell
docker compose exec resourcemanager bash -lc "hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar -D mapreduce.job.name=US_Accidents_Severity_Count -D mapreduce.job.reduces=1 -files /jobs/mapreduce/mapper.py,/jobs/mapreduce/reducer.py -input /user/hadoop/raw/US_Accidents_March23.csv -output /user/hadoop/output/mapreduce_severity -mapper 'python3 mapper.py' -reducer 'python3 reducer.py' -combiner 'python3 reducer.py'"
```

Verifikasi hasil:

``` powershell
docker compose exec namenode hdfs dfs -ls /user/hadoop/output/mapreduce_severity
docker compose exec namenode hdfs dfs -cat /user/hadoop/output/mapreduce_severity/part-00000
```

Untuk menyimpan hasil ke komputer host:

``` powershell
New-Item -ItemType Directory -Force .\output\tambahan | Out-Null
docker compose exec namenode hdfs dfs -get -f /user/hadoop/output/mapreduce_severity/part-00000 /tmp/mapreduce_severity.txt
docker compose cp namenode:/tmp/mapreduce_severity.txt .\output\tambahan\mapreduce_severity.txt
```

### 7.4 Verifikasi YARN

Daftar seluruh aplikasi YARN:

``` powershell
docker compose exec resourcemanager yarn application -list -appStates ALL
```

Contoh pengujian Hadoop MapReduce bawaan (Pi):

``` powershell
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.3.jar pi 10 15
```

## 8. Apache Spark dan JupyterLab

### 8.1 Daftar Notebook Repository

README ini hanya mendokumentasikan empat notebook yang tercantum pada
repository GitHub:

| Notebook                                                                                                                                  | Fungsi                                                                           |   Urutan |
|:------------------------------------------------------------------------------------------------------------------------------------------|:---------------------------------------------------------------------------------|---------:|
| [01_data_cleaning.ipynb](https://github.com/akhmaddany234/us-accidents-big-data-analytics/blob/main/notebooks/01_data_cleaning.ipynb)     | Data cleaning, transformasi, penyimpanan Parquet, dan pemeriksaan kualitas data. |        1 |
| [02_analisis_bisnis.ipynb](https://github.com/akhmaddany234/us-accidents-big-data-analytics/blob/main/notebooks/02_analisis_bisnis.ipynb) | Analisis bisnis menggunakan Spark DataFrame API dan Spark SQL.                   |        2 |
| [03_visualisasi.ipynb](https://github.com/akhmaddany234/us-accidents-big-data-analytics/blob/main/notebooks/03_visualisasi.ipynb)         | Visualisasi hasil analisis.                                                      |        3 |
| [visualisasi.ipynb](https://github.com/akhmaddany234/us-accidents-big-data-analytics/blob/main/notebooks/visualisasi.ipynb)               | Notebook visualisasi tambahan yang juga tersedia di repository.                  | Tambahan |

Notebook `visualisasi.ipynb` dicantumkan karena memang ada pada daftar
repository. Periksa isi notebook tersebut sebelum menjalankannya jika
materinya beririsan dengan `03_visualisasi.ipynb`.

### 8.2 Menjalankan JupyterLab

Buka JupyterLab:

<http://localhost:8888/lab>

Jalankan notebook utama secara berurutan. Pastikan kernel menggunakan
Python dari container Jupyter dan Spark dapat terhubung ke:

``` text
Spark master: spark://spark-master:7077
HDFS:         hdfs://namenode:8020
```

### 8.3 Notebook 01 — Data Cleaning

File: `notebooks/01_data_cleaning.ipynb`

Tahapan utama:

1.  Membuat SparkSession.
2.  Membaca CSV dari HDFS.
3.  Memeriksa skema, tipe data, nilai null, dan duplikasi.
4.  Memvalidasi nilai dan rentang kolom.
5.  Menangani nilai temperatur dan visibility.
6.  Melakukan transformasi dan feature engineering.
7.  Menyimpan data bersih dalam format Parquet ke HDFS.

Lokasi hasil cleaning yang digunakan pada proses lanjutan:

``` text
/user/hadoop/tambahan/clean/us_accidents_parquet
```

### 8.4 Hasil validasi kualitas data

Hasil eksekusi yang tercatat:

| Pemeriksaan                     |           Hasil |
|:--------------------------------|----------------:|
| Input dari proses cleaning awal | 7.728.141 baris |
| Invalid rows removed            |               0 |
| Duplicates removed              |               0 |
| Final rows                      |       7.728.141 |
| Final columns                   |              18 |
| Median temperature              |         64.0 °F |
| Median visibility               |        10.0 mil |

Pemeriksaan awal mencatat 32 nilai temperatur yang invalid atau null
untuk ditangani. Setelah proses koreksi, seluruh kolom pada hasil akhir
tercatat memiliki 0 null. Nilai tersebut merupakan hasil run proyek yang
terdokumentasi, bukan jaminan hasil untuk dataset atau konfigurasi lain.

Skema hasil akhir terdiri dari `ID`, `Start_Time`, `Severity`, `State`,
`Weather_Condition`, `Temperature(F)`, `Visibility(mi)`, `City`,
`County`, `Start_Lat`, `Start_Lng`, `Temperature_Corrected`,
`Visibility_Corrected`, `Year`, `Month`, `Day`, `Hour`, dan `DayOfWeek`.

### 8.5 Notebook 02 — Analisis Bisnis

File: `notebooks/02_analisis_bisnis.ipynb`

Analisis dilakukan menggunakan Spark DataFrame API dan Spark SQL. Hasil
yang tercatat mencakup:

- `hourly_accidents`
- `severity_by_hour`
- `weather_distribution`
- `weather_statistics`
- `weather_severity_share`
- `accidents_by_state`
- `accidents_by_city`
- `accidents_by_county`
- `accidents_location`

Gunakan output agregasi untuk interpretasi dan visualisasi. Jangan
memindahkan seluruh dataset mentah ke Pandas.

### 8.6 Notebook 03 — Visualisasi

Notebook visualisasi utama: `notebooks/03_visualisasi.ipynb`.

Notebook tambahan yang juga tercantum di repository:
`notebooks/visualisasi.ipynb`. Jalankan jika memang berisi visualisasi
atau materi tambahan yang berbeda; notebook ini bukan tahap wajib
terpisah jika isinya sama dengan notebook utama.

Tahapan:

1.  Membaca hasil agregasi Spark.
2.  Mengambil data agregat yang diperlukan ke Pandas.
3.  Membuat grafik menggunakan Matplotlib.
4.  Menyimpan grafik ke direktori output.
5.  Memberikan interpretasi berdasarkan hasil aktual.

## 9. Kafka dan Cassandra

Komponen streaming menggunakan:

- Kafka topic: `uas-accidents-v1`
- Jumlah partisi: 3
- Replication factor: 1
- Cassandra keyspace: `uas_accidents`
- Cassandra table: `ringkasan_per_menit`

### 9.1 Menjalankan Kafka dan Cassandra

Pastikan service aktif:

``` powershell
docker compose up -d kafka cassandra
docker compose ps kafka cassandra
```

Periksa Cassandra:

``` powershell
docker compose exec cassandra nodetool status
```

Periksa daftar topic Kafka:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Buat topic jika belum tersedia:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic uas-accidents-v1 --partitions 3 --replication-factor 1
```

Periksa detail topic:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic uas-accidents-v1
```

### 9.2 Menyiapkan schema Cassandra

Salin schema ke container dan jalankan CQL:

``` powershell
docker compose cp .\config\cassandra\schema.cql cassandra:/tmp/uas-schema.cql
docker compose exec cassandra cqlsh -f /tmp/uas-schema.cql
```

Periksa keyspace dan tabel:

``` powershell
docker compose exec cassandra cqlsh -e "DESCRIBE KEYSPACE uas_accidents;"
```

Tabel yang digunakan:

``` sql
CREATE TABLE uas_accidents.ringkasan_per_menit (
    run_id text,
    state text,
    hari date,
    waktu_mulai timestamp,
    jumlah bigint,
    severity4 bigint,
    PRIMARY KEY ((run_id, state, hari), waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);
```

Gunakan `schema.cql` sebagai sumber schema utama repository. Pernyataan
SQL di atas menjelaskan struktur tabel yang digunakan.

## 10. Persiapan Event dan Kafka Producer

File event yang digunakan oleh producer: `output/tambahan/events.jsonl`.

Script producer: `jobs/streaming/produce_events.sh`

Tahap ini tidak memerlukan notebook terpisah. Siapkan atau ekspor event
ke format JSON Lines dari data hasil pemrosesan Spark, lalu simpan file
pada lokasi berikut:

``` text
output/tambahan/events.jsonl
```

File tersebut berisi 100.000 baris event dengan ukuran sekitar 8,29 MB.

Periksa jumlah baris di PowerShell:

``` powershell
(Get-Content .\output\tambahan\events.jsonl | Measure-Object -Line).Lines
```

Salin event dan script producer ke container Kafka:

``` powershell
docker compose cp .\output\tambahan\events.jsonl kafka:/tmp/uas-events.jsonl
docker compose cp .\jobs\streaming\produce_events.sh kafka:/tmp/uas-producer.sh
```

Jalankan producer:

``` powershell
docker compose exec kafka bash /tmp/uas-producer.sh uas-accidents-v1 /tmp/uas-events.jsonl
```

Output yang diharapkan dari script untuk run ini:

``` text
Submitted 100000 lines; verify broker offsets and Cassandra totals.
```

Kalimat tersebut adalah pesan dari script producer. Jangan ketik kalimat
itu sebagai perintah PowerShell.

Periksa offset topic:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic uas-accidents-v1
```

Untuk melihat contoh event:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic uas-accidents-v1 --from-beginning --max-messages 2
```

## 11. Spark Structured Streaming

Script utama:

``` text
jobs/streaming/streaming.py
```

Aplikasi membaca event dari Kafka, mem-parsing JSON, menerapkan
watermark dua menit, mengelompokkan event dalam window satu menit
berdasarkan state, lalu menghitung jumlah kecelakaan dan jumlah Severity
4.

**Catatan interpretasi waktu:** implementasi streaming yang digunakan
menghitung window berdasarkan timestamp kedatangan Kafka
(`replay_time`), bukan `original_time` dari waktu kejadian historis pada
dataset. Karena itu, agregasi per menit menggambarkan waktu
replay/penerimaan event.

Output streaming:

- Cassandra: `uas_accidents.ringkasan_per_menit`
- HDFS snapshots:
  `/user/hadoop/tambahan/stream/snapshots/uas-accidents-v1`
- HDFS checkpoint:
  `/user/hadoop/tambahan/stream/checkpoints/uas-accidents-v1`

### 11.1 Menjalankan Spark Streaming dari PowerShell

Contoh parameter yang digunakan pada run proyek:

``` powershell
$opts = @(
    '--master', 'spark://spark-master:7077',
    '--driver-memory', '512m',
    '--executor-memory', '896m',
    '--executor-cores', '1',
    '--total-executor-cores', '1',
    '--conf', 'spark.driver.host=jupyter',
    '--conf', 'spark.driver.bindAddress=0.0.0.0',
    '--conf', 'spark.sql.shuffle.partitions=4',
    '--conf', 'spark.sql.session.timeZone=UTC',
    '--conf', 'spark.cassandra.connection.host=cassandra',
    '--conf', 'spark.jars.ivy=/tmp/.ivy2'
)

$packages = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1'
$topic = 'uas-accidents-v1'

docker compose exec jupyter /opt/spark/bin/spark-submit @opts --packages $packages /home/spark/jobs/streaming/streaming.py $topic
```

Jalankan perintah tersebut dari PowerShell, bukan CMD. Biarkan proses
berjalan sampai seluruh offset Kafka diproses dan log menunjukkan batch
yang telah di-commit serta tidak ada offset tertinggal. Jangan
menjalankan producer berulang kali kecuali memang ingin mengirim ulang
event.

### 11.2 Verifikasi Kafka

Pada run yang berhasil, offset akhir yang tercatat adalah:

| Partisi   | Offset akhir |
|:----------|-------------:|
| 0         |       33.940 |
| 1         |       29.772 |
| 2         |       36.288 |
| **Total** |  **100.000** |

Periksa ulang dengan:

``` powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic uas-accidents-v1
```

### 11.3 Verifikasi Cassandra

Periksa data:

``` powershell
docker compose exec cassandra cqlsh -e "SELECT * FROM uas_accidents.ringkasan_per_menit LIMIT 20;"
```

Periksa jumlah baris agregasi:

``` powershell
docker compose exec cassandra cqlsh -e "SELECT COUNT(*) FROM uas_accidents.ringkasan_per_menit;"
```

Periksa total event dan Severity 4:

``` powershell
docker compose exec cassandra cqlsh -e "SELECT SUM(jumlah), SUM(severity4) FROM uas_accidents.ringkasan_per_menit;"
```

Hasil verifikasi yang tercatat pada run proyek:

| Pemeriksaan                     |                  Hasil |
|:--------------------------------|-----------------------:|
| Jumlah baris agregasi Cassandra |                    139 |
| Total `jumlah`                  |                100.000 |
| Total `severity4`               |                  1.919 |
| Snapshot HDFS                   | batch_0 sampai batch_6 |
| Commit checkpoint HDFS          |             0 sampai 6 |

Hasil tersebut merupakan bukti dari eksekusi yang tercatat. Nilai dapat
berbeda jika event dikirim ulang, topic tidak dikosongkan, atau
checkpoint dan tabel menggunakan run yang berbeda.

## 12. Audit Output dan Bukti Proyek

### 12.1 Memeriksa output lokal

``` powershell
Get-ChildItem .\output\tambahan -Recurse | Select-Object FullName, Length
```

Jika file tersedia, periksa hasil validasi dan streaming:

``` powershell
Get-Content .\output\tambahan\quality.json
Get-Content .\output\tambahan\stream_uas-accidents-v1.json
```

Periksa file event:

``` powershell
Get-Item .\output\tambahan\events.jsonl
(Get-Content .\output\tambahan\events.jsonl | Measure-Object -Line).Lines
```

### 12.2 Memeriksa output HDFS

``` powershell
docker compose exec namenode hdfs dfs -ls -R /user/hadoop/tambahan
```

Ukuran data Parquet hasil cleaning:

``` powershell
docker compose exec namenode hdfs dfs -du -s -h /user/hadoop/tambahan/clean/us_accidents_parquet
```

Snapshot streaming:

``` powershell
docker compose exec namenode hdfs dfs -ls /user/hadoop/tambahan/stream/snapshots/uas-accidents-v1
```

Checkpoint streaming:

``` powershell
docker compose exec namenode hdfs dfs -ls /user/hadoop/tambahan/stream/checkpoints/uas-accidents-v1/commits
```

### 12.3 Screenshot yang disarankan untuk laporan

1.  Docker Compose: daftar service dan status container.
2.  HDFS: direktori raw dan Parquet hasil cleaning.
3.  MapReduce: hasil `part-00000` dan riwayat YARN.
4.  Spark Master Dashboard: worker dan aplikasi Spark.
5.  Data Cleaning: ringkasan jumlah baris, kolom, dan hasil validasi.
6.  Analisis bisnis dan visualisasi: grafik beserta interpretasi.
7.  Kafka: detail topic dan offset tiga partisi.
8.  Cassandra: hasil query agregasi.
9.  Structured Streaming: log `COMMITTED BATCH` dan progress saat offset
    sudah habis diproses.

## 13. Troubleshooting

### Docker Compose service tidak berjalan

``` powershell
docker compose ps -a
docker compose logs --tail 100 kafka
docker compose logs --tail 100 cassandra
```

Jalankan kembali service yang dibutuhkan:

``` powershell
docker compose up -d kafka cassandra
```

### Kafka tidak dapat diakses

Pastikan service Kafka berstatus running dan broker dapat dijangkau dari
jaringan Docker menggunakan `kafka:9092`.

``` powershell
docker compose ps kafka
docker compose logs --tail 100 kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Jika offset masih nol, periksa apakah producer sudah dijalankan dan
apakah event benar-benar masuk ke topic.

### Cassandra belum memiliki data

Cassandra tidak otomatis berisi hasil hanya karena schema sudah dibuat.
Pastikan:

1.  Cassandra berstatus `UN` pada `nodetool status`.
2.  Schema keyspace dan tabel sudah dibuat.
3.  Producer telah mengirim event ke Kafka.
4.  Aplikasi Structured Streaming sedang atau sudah berhasil memproses
    event.
5.  Log menampilkan batch yang berhasil di-commit.

### Spark menunggu resource

Periksa Spark Master Dashboard di <http://localhost:8080>. Pastikan
worker berstatus `ALIVE` dan memiliki core serta memori yang tersedia.
Hentikan aplikasi Spark yang tidak diperlukan jika resource worker
terbatas.

### Pandas tidak dapat membaca Parquet

Jika `pandas.read_parquet()` menampilkan pesan bahwa `pyarrow` atau
`fastparquet` tidak tersedia, gunakan Spark untuk membaca Parquet atau
tambahkan dependency `pyarrow` ke image Jupyter lalu rebuild image.
Jangan membaca seluruh dataset besar ke Pandas.

### Perintah PowerShell dijalankan di CMD

Variabel seperti `$opts`, `$packages`, dan `$topic` merupakan sintaks
PowerShell. Buka PowerShell untuk menjalankan contoh perintah tersebut.
Perintah Docker sederhana dapat dijalankan dari CMD maupun PowerShell.

## 14. Menghentikan dan Menjalankan Ulang

Hentikan container tanpa menghapus volume:

``` powershell
docker compose stop
```

Jalankan kembali:

``` powershell
docker compose start
docker compose ps -a
```

Untuk rebuild setelah perubahan konfigurasi atau Dockerfile:

``` powershell
docker compose up -d --build
```

**Jangan gunakan `docker compose down -v` jika ingin mempertahankan
volume HDFS, checkpoint, dan data service.** Opsi `-v` dapat menghapus
volume.

Jika aplikasi Structured Streaming dihentikan, checkpoint yang sama
perlu dipertahankan untuk melanjutkan query secara konsisten. Jangan
menghapus checkpoint untuk sekadar mengatasi error tanpa memahami
konsekuensi terhadap offset dan agregasi.

## 15. GitHub

Sebelum push, pastikan `.gitignore` mengecualikan dataset mentah, file
environment, cache, checkpoint, dan output besar.

Contoh `.gitignore`:

``` gitignore
data/
.env
.env.*
!.env.example
__pycache__/
*.py[cod]
.ipynb_checkpoints/
.venv/
venv/
*.log
output/**/*.parquet
output/**/*.pkl
output/**/*.model
output/**/checkpoints/
output/**/snapshots/
.DS_Store
Thumbs.db
```

Periksa file yang akan di-commit:

``` powershell
git status
```

Commit dan push:

``` powershell
git add .
git status
git commit -m "Finalisasi proyek UAS Big Data Analytics"
git branch -M main
git push -u origin main
```

Ganti URL remote sesuai repository GitHub yang digunakan. Jangan pernah
mengunggah password, token, credential, atau file `.env`.

## 16. Ringkasan Status Implementasi

| Komponen             | Hasil yang terdokumentasi                                        |
|:---------------------|:-----------------------------------------------------------------|
| Docker dan Hadoop    | Container Hadoop dijalankan                                      |
| HDFS                 | Dataset mentah dan hasil Parquet tersimpan                       |
| MapReduce            | Job Severity dijalankan; verifikasi output melalui HDFS/YARN     |
| Data Cleaning        | 7.728.141 baris, 18 kolom                                        |
| Validasi kualitas    | 0 null pada hasil akhir                                          |
| Analisis bisnis      | Agregasi waktu, severity, cuaca, state, city, county, dan lokasi |
| Visualisasi          | Notebook visualisasi dijalankan                                  |
| Kafka                | 100.000 event dikirim pada run yang tercatat                     |
| Structured Streaming | Batch diproses dan snapshot disimpan ke HDFS                     |
| Cassandra            | 139 baris agregasi; total jumlah 100.000                         |
| YARN                 | Verifikasi aplikasi dan pengujian job tersedia                   |

## 17. Catatan Reproduksibilitas

Untuk menjalankan proyek pada komputer lain:

1.  Clone repository.
2.  Siapkan dataset Kaggle di folder `data/`.
3.  Pastikan `docker-compose.yml` memuat semua service yang
    didokumentasikan.
4.  Jalankan `docker compose config --services` untuk memvalidasi
    konfigurasi.
5.  Build dan jalankan container.
6.  Jalankan tahapan HDFS, MapReduce, lalu notebook sesuai urutan:
    `01_data_cleaning.ipynb`, `02_analisis_bisnis.ipynb`, dan
    `03_visualisasi.ipynb`.
7.  Siapkan file event JSONL, jalankan Kafka producer, Structured
    Streaming, lalu verifikasi hasil Cassandra jika ingin mereproduksi
    pipeline streaming.

Hasil eksperimen, metrik model, offset Kafka, dan agregasi Cassandra
dalam README ini adalah hasil run yang tercatat pada saat proyek
dikerjakan. Untuk eksperimen baru, jalankan ulang proses dan perbarui
angka berdasarkan output aktual.

## 18. cara hapus data 
```powersell
docker compose exec namenode hdfs dfs -rm -r /user/hadoop/clean/nama_file
```
