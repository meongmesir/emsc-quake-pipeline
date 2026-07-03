# EMSC Real-Time Earthquake Data Pipeline & Machine Learning

Sistem Data Engineering *end-to-end* yang mengambil, memproses, dan memvisualisasikan data gempa bumi secara global — baik secara historis (Batch) maupun waktu nyata (Stream) — dari European-Mediterranean Seismological Centre (EMSC). Pipeline ini dilengkapi dengan Machine Learning (**DBSCAN + KNN** untuk Clustering zona seismik, dan **Isolation Forest** untuk deteksi anomali gempa).

---

## 🏗️ Arsitektur Sistem

```mermaid
graph TD
    SourceBatch["EMSC REST API<br/>Historical Data"]
    SourceStream["EMSC WebSocket<br/>Real-Time Data"]

    Airflow["Apache Airflow<br/>Batch Scheduler"]
    Kafka["Apache Kafka<br/>Message Broker"]
    Producer["Stream Producer<br/>Python WebSocket"]
    Consumer["Stream Consumer<br/>Python Kafka"]

    DB[("PostgreSQL<br/>Data Warehouse")]
    ML["ML Training & Prediction<br/>DBSCAN + KNN + IsolationForest"]

    Grafana["Grafana<br/>BI Dashboards"]
    KafkaUI["Kafka UI<br/>Stream Monitor"]
    ELK["Filebeat + Elasticsearch<br/>+ Kibana Log Monitor"]
    Alert["Alerting<br/>Telegram / Email"]

    SourceBatch --> |REST GET| Airflow
    Airflow --> |Ingest Historis| DB

    SourceStream --> |WSS| Producer
    Producer --> |Publish| Kafka
    Kafka --> |Subscribe| Consumer
    Consumer --> |Sub-second Insert| DB

    DB --> |Train Model| ML
    ML --> |Update Cluster & Anomaly| DB

    DB --> |Query Analytics| Grafana

    Airflow -.-> |Logs| ELK
    Producer -.-> |Logs| ELK
    Consumer -.-> |Logs| ELK
    Kafka -.-> |Monitor| KafkaUI
    Airflow -.-> |On Failure| Alert
```

---

## 🎯 Tujuan Dashboard & Insight Bisnis

Sistem ini memiliki **3 Dashboard Utama** di Grafana, dirancang untuk mendukung pengambilan keputusan bagi analis seismologi maupun operator kebencanaan:

### 1. Dashboard Batch Historical & ML Clustering
**Tujuan:** Memberikan pemahaman mendalam tentang pola aktivitas gempa historis.
- **Geomap Clustering:** Memetakan zona seismik aktif, dikelompokkan otomatis oleh model DBSCAN berdasarkan koordinat geografis dan karakteristik seismik.
- **Distribusi Kedalaman & Magnitudo:** Memperlihatkan proporsi gempa dangkal (berpotensi merusak) vs. gempa dalam.
- **Anomali ML:** Menyorot gempa dengan karakteristik tidak wajar (Isolation Forest) sehingga analis dapat fokus meneliti *rare seismic event*.
- **Keputusan:** Membantu otoritas kebencanaan memprioritaskan mitigasi di zona cluster dengan frekuensi tinggi.

### 2. Dashboard Stream Real-Time
**Tujuan:** Pemantauan *live* detik per detik untuk kewaspadaan dini.
- Menampilkan gempa bumi terbaru di seluruh dunia dengan latensi per milidetik via Kafka → Consumer → PostgreSQL → Grafana.
- Cocok digunakan sebagai layar *Command Center* agar operator langsung tahu ketika terjadi guncangan besar.

### 3. Pipeline System Monitoring
**Tujuan:** Memantau kesehatan infrastruktur pipeline secara internal.
- Mengukur jumlah data yang masuk, log eksekusi Airflow, dan status pipeline.
- Engineer dapat langsung troubleshoot jika ada DAG yang gagal.

---

## 🧠 Machine Learning

Sistem menggunakan **dua model** yang dilatih secara mingguan oleh DAG `ml_training_pipeline` di Airflow:

| Model | Algoritma | Tujuan |
|---|---|---|
| Clustering | **DBSCAN + KNN** | Mengelompokkan gempa berdasarkan kedalaman, magnitudo, dan koordinat geografis menjadi zona seismik. KNN digunakan agar prediksi bisa dilakukan untuk setiap event baru. |
| Anomaly Detection | **Isolation Forest** | Mendeteksi gempa yang memiliki karakteristik tidak wajar (magnitudo sangat besar di kedalaman ekstrem, dll). Threshold contamination = 5%. |

Model disimpan di folder `models/` (`dbscan_knn.pkl`, `iforest.pkl`, `scaler.pkl`) dan dipanggil langsung oleh `ml_predict.py` setiap kali ada event baru masuk — baik dari jalur batch maupun stream.

---

## 🚀 Cara Menjalankan Project

### Langkah 1 — Setup Awal (Sekali Saja)
```bash
# Clone repo dan masuk folder
git clone <repo>
cd emsc-quake-pipeline

# Salin file environment dan isi credential
cp .env.example .env
# Edit .env: isi TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID untuk alerting

# Jalankan semua service (PostgreSQL, Kafka, Airflow, Grafana, ELK, dll)
docker-compose up -d

# Tunggu ~2 menit agar semua service siap

# Inisialisasi tabel database
docker-compose exec airflow-worker python /opt/airflow/scripts/init_db.py
```

### Langkah 2 — Jalankan Stream Pipeline (Real-Time)
Buka 2 terminal terpisah:
```bash
# Terminal 1: Consumer (menerima dari Kafka, simpan ke DB)
docker-compose exec airflow-worker python /opt/airflow/scripts/stream_consumer.py

# Terminal 2: Producer (ambil dari WebSocket EMSC, kirim ke Kafka)
docker-compose exec airflow-worker python /opt/airflow/scripts/stream_producer.py
```

### Langkah 3 — Trigger Batch & ML di Airflow
Buka Airflow UI di `http://localhost:8080`, lalu:
1. Aktifkan dan trigger DAG `batch_earthquake_ingest` (ingest data historis)
2. Aktifkan dan trigger DAG `data_quality_check` (cek kualitas data)
3. Aktifkan dan trigger DAG `ml_training_pipeline` (latih model ML)

### Langkah 4 — Deploy Dashboard Grafana
```bash
python push_dashboards.py
```

---

## 🌐 Akses UI

| Service | URL | Credential |
|---|---|---|
| **Grafana** (BI Dashboard) | http://localhost:3000 | admin / changeme |
| **Airflow** (Batch & ML Scheduler) | http://localhost:8080 | admin / admin |
| **Kafka UI** (Stream Monitor) | http://localhost:8081 | — (no auth) |
| **Kibana** (Log Monitor) | http://localhost:5601 | — (no auth) |
| **PostgreSQL** (Database) | localhost:5432 | Lihat `.env` |

---

## 🔔 Alerting

Sistem akan mengirim notifikasi otomatis ke **Telegram** (dan/atau Email) setiap kali ada DAG Airflow yang gagal. Untuk mengaktifkan:
1. Buat Telegram Bot via [@BotFather](https://t.me/BotFather)
2. Isi `TELEGRAM_BOT_TOKEN` dan `TELEGRAM_CHAT_ID` di file `.env`
3. Restart Airflow: `docker-compose restart airflow-worker airflow-scheduler`

---

## 🔍 Data Quality

DAG `data_quality_check` dijalankan harian dan melakukan pengecekan otomatis pada tabel `raw_earthquake_events`:
- Null check: `latitude`, `longitude`, `magnitude`, `event_time`
- Range check: koordinat valid, magnitudo 0–10, kedalaman 0–800 km
- Duplikasi: tidak ada ID yang sama
- Future event: tidak ada data dengan waktu di masa depan

Hasil dicatat di tabel `data_quality_log` di PostgreSQL.

---

## 🛠️ Troubleshooting

| Masalah | Solusi |
|---|---|
| DAG tidak muncul di Airflow | Cek `sys.path.insert` di atas file DAG, pastikan folder `scripts` ter-mount di docker-compose |
| Kafka timeout saat connect | Tunggu 2–3 menit setelah `docker-compose up`, Zookeeper & Kafka butuh waktu *warm up* |
| Grafana panel kosong | Pastikan datasource PostgreSQL aktif, lalu run `push_dashboards.py` ulang |
| Prediksi ML selalu cluster -1 | Trigger dahulu DAG `ml_training_pipeline` agar model `.pkl` ter-generate |
| Kibana tidak ada data | Pastikan Filebeat berjalan: `docker-compose logs filebeat` |
