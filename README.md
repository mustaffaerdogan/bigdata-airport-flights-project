# Big Data Airport Flights Pipeline

Kaggle Airport Flights Dataset'ini kullanarak gerçek zamanlı big data işleme pipeline'ı.

## 📦 Dataset

**Kaggle Dataset:** [Flight Delay and Cancellation Data](https://www.kaggle.com/datasets/usdot/flight-delays)
- **Kaynak:** U.S. Department of Transportation
- **Boyut:** ~42 MB (CSV)
- **Kayıt Sayısı:** ~300,000+ flights
- **Özellikler:** 23 kolon (departure/arrival times, delays, carriers, airports, etc.)

## 🏗️ Mimari

```
flights.csv → Producer → Kafka → Spark Streaming → HDFS (Parquet) + MSSQL
```

## 📁 Klasör Yapısı

```
bigdata-flight-pipeline/
├── docker-compose.yml          # Tüm servislerin orkestrasyonu
├── data/
│   └── flights.csv             # Kaggle dataset (lokal)
├── hdfs/                       # HDFS data volumes (otomatik oluşur)
│   ├── namenode-data/
│   └── datanode-data/
├── jars/                       # External JAR files
│   └── mssql-jdbc.jar          # SQL Server JDBC driver (indirmeniz gerekiyor)
├── producer/                    # Kafka Producer Service
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── spark-job/                  # Spark Streaming Job
│   ├── Dockerfile
│   └── spark_stream.py
└── sql/                        # SQL scripts
    └── init_tables.sql         # MSSQL table definitions
```

## 🚀 Kurulum

### 0. Projeyi Klonlama

```bash
git clone <repository-url>
cd bigdata-airport-flights-project
```

**Önemli:** Projeyi klonladıktan sonra aşağıdaki dosyaların mevcut olduğunu kontrol edin:
- ✅ `docker-compose.yml`
- ✅ `producer/producer.py`
- ✅ `spark-job/spark_stream.py`
- ✅ `sql/init_tables.sql`
- ✅ `jars/mssql-jdbc.jar` (veya adım 2'de indirilecek)
- ✅ `data/` klasörü (flights.csv indirmeniz gerekecek)

### 1. Gereksinimler

- Docker Desktop
- Git
- Python 3.10+ (local development için)
- En az 8GB RAM (Docker Desktop için)
- Git

### 2. Projeyi Klonlama

```bash
git clone <repository-url>
cd bigdata-airport-flights-project
```

### 3. Gerekli Dosyaları İndirme

#### A) MSSQL JDBC Driver (GEREKLİ ✅)

**Not:** Bu dosya projeyle birlikte commit edilmiştir. Eğer eksikse:

```bash
# Windows PowerShell
cd jars
Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre8/mssql-jdbc-12.4.2.jre8.jar" -OutFile "mssql-jdbc.jar"
```

Veya manuel olarak:
1. https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc
2. En son versiyonu indirin (ör: 12.4.2.jre8)
3. `jars/mssql-jdbc.jar` olarak kaydedin

#### B) Dataset (GEREKLİ ✅)

**Kaggle'dan flights.csv indirin:**

1. **Kaggle Dataset:** https://www.kaggle.com/datasets/usdot/flight-delays
2. `flights.csv` dosyasını indirin
3. `data/flights.csv` olarak kaydedin

**Alternatif:** Herhangi bir uçuş veri seti kullanabilirsiniz (CSV format, aynı kolon yapısında)

**Dosya Yapısı Kontrol:**
```bash
bigdata-airport-flights-project/
├── data/
│   └── flights.csv          # ✅ GEREKLİ
├── jars/
│   └── mssql-jdbc.jar       # ✅ GEREKLİ
├── producer/
├── spark-job/
└── docker-compose.yml
```

#### C) Kurulum Doğrulama (Opsiyonel)

Gerekli dosyaların tamamlandığını doğrulamak için:

**Linux/Mac:**
```bash
chmod +x verify-setup.sh
./verify-setup.sh
```

**Windows (PowerShell):**
```powershell
.\verify-setup.ps1
```

Bu script şunları kontrol eder:
- ✅ JDBC driver varlığı
- ✅ Dataset varlığı
- ✅ Docker kurulumu
- ✅ Klasör yapısı

### 4. Servisleri Başlatma

```bash
# Tüm servisleri başlat
docker-compose up -d

# Logları izle
docker-compose logs -f

# Sadece belirli servisleri başlat (önerilen - sırayla)
docker-compose up -d zookeeper kafka
docker-compose up -d hadoop-namenode hadoop-datanode
docker-compose up -d spark-master spark-worker
docker-compose up -d mssql
# MSSQL'in hazır olmasını bekleyin (30-60 saniye)
docker-compose up -d producer spark-job
```

### 5. MSSQL Tablolarını Oluşturma

MSSQL container'ı hazır olduktan sonra:

```bash
# MSSQL container'a bağlan
docker exec -it bigdata-airport-flights-project-mssql-1 /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "YourStrong!Passw0rd"

# SQL script'i çalıştır
:r /docker-entrypoint-initdb.d/init_tables.sql
GO
```

Veya manuel olarak (önerilen):

```bash
docker exec -i bigdata-airport-flights-project-mssql-1 /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "YourStrong!Passw0rd" -C -i /docker-entrypoint-initdb.d/init_tables.sql
```

**Not:** `-C` flag'i SSL sertifika doğrulamasını atlar (development için).

## 📊 Servisler ve Portlar

| Servis | Port | URL |
|--------|------|-----|
| Kafka | 9092 | - |
| Zookeeper | 2181 | - |
| HDFS Namenode | 9870 | http://localhost:9870 |
| Spark Master | 8080 | http://localhost:8080 |
| MSSQL | 1433 | localhost:1433 |

## 🔍 Veri Akışı

1. **Producer**: `flights.csv` dosyasını okuyup JSON formatında Kafka'ya gönderir
2. **Kafka**: Mesajları buffer'lar ve Spark'a iletir
3. **Spark Streaming**: 
   - Kafka'dan stream okur
   - Veriyi parse eder ve işler
   - HDFS'e Parquet formatında yazar (30 saniye batch)
   - MSSQL'e gerçek zamanlı yazar (30 saniye batch)
   - **Analytics**: Havalimanı bazında aggregation hesaplar (60 saniye batch)

## 📈 Veri İşleme ve Analytics

### Stream Processing
- **Delay Calculation**: `arr_delay` ve `dep_delay` kolonları kullanılır
- **Delay Flag**: `is_delayed` (1 = gecikme var, 0 = zamanında)
- **Real-time Updates**: Her 30 saniyede bir micro-batch işlenir

### Analytics & Aggregations
- **Airport Statistics**: Havalimanı bazında performans metrikleri
  - Toplam uçuş sayısı
  - Ortalama gecikme süresi
  - En yüksek/en düşük gecikme
  - Zamanında/gecikmeli uçuş sayıları
  - Zamanında kalkış yüzdesi
- **Real-time Dashboards**: MSSQL üzerinden sorgulanabilir
- **Historical Analysis**: HDFS Parquet dosyaları üzerinden batch analytics

## 🗄️ MSSQL Tabloları

### FlightStream
Gerçek zamanlı flight verileri (tüm kolonlar + `delay_minutes`, `is_delayed`)

### AirportSummary
Havalimanı bazında özet istatistikler (Spark aggregation ile otomatik güncellenir)
- `airport_code`: Havalimanı kodu
- `total_flights`: Toplam uçuş sayısı
- `avg_delay`: Ortalama gecikme (dakika)
- `max_delay`: Maksimum gecikme
- `min_delay`: Minimum gecikme
- `on_time_count`: Zamanında uçuş sayısı
- `delayed_count`: Gecikmeli uçuş sayısı
- `on_time_percentage`: Zamanında kalkış yüzdesi

## 🎯 Kullanılan Büyük Veri Teknolojileri

| Teknoloji | Versiyon | Kullanım Amacı |
|-----------|----------|----------------|
| **Apache Kafka** | 7.5.0 | Gerçek zamanlı mesaj kuyruğu ve stream buffering |
| **Apache Spark** | 3.5.0 | Streaming data processing ve analytics |
| **Hadoop HDFS** | 3.2.1 | Distributed file storage (Parquet format) |
| **Zookeeper** | 7.5.0 | Kafka cluster koordinasyonu |
| **MSSQL Server** | 2019 | Relational database ve SQL analytics |
| **Python** | 3.10 | Producer application ve data generation |
| **Docker** | - | Container orchestration |

## 📦 Git ve Dosya Yönetimi

### Hangi Dosyalar Git'e Dahil?

**✅ Commit edilen dosyalar:**
- Tüm kaynak kodlar (`.py`, `.yml`, `.sql`)
- Dockerfile'lar
- README ve dökümantasyon
- `.gitignore`
- `jars/mssql-jdbc.jar` (Projenin çalışması için gerekli)
- `data/flights.csv` (Eğer <50MB ise) veya indirme talimatları

**❌ Git'e dahil edilmeyenler:**
- Docker volume'ları (`hdfs/`, `mssql-data/`)
- Log dosyaları
- Geçici dosyalar
- Python cache (`__pycache__/`)
- IDE ayarları (`.vscode/`, `.idea/`)

**Not:** `flights.csv` dosyası büyük olduğu için (>50MB) genellikle ignore edilir. 
Ancak proje çalışması için **mutlaka gereklidir**. README'deki indirme talimatlarını takip edin.

## 🐛 Sorun Giderme

### Dosya bulunamıyor hataları
```bash
# Gerekli dosyaların varlığını kontrol edin
ls data/flights.csv
ls jars/mssql-jdbc.jar

# Yoksa yukarıdaki kurulum adımlarını takip edin
```

### Producer çalışmıyor
```bash
docker-compose logs producer
# flights.csv dosyasının data/ klasöründe olduğundan emin olun
```

### Spark job hata veriyor
```bash
docker-compose logs spark-job
# MSSQL JDBC driver'ın jars/ klasöründe olduğundan emin olun
# MSSQL'in hazır olduğundan emin olun (30-60 saniye bekleyin)
```

### HDFS bağlantı hatası
```bash
docker-compose logs hadoop-namenode
# HDFS'in tamamen başlamasını bekleyin (1-2 dakika)
```

### MSSQL bağlantı hatası
```bash
docker-compose logs mssql
# Container'ın tamamen başlamasını bekleyin
# Tabloların oluşturulduğundan emin olun
```

## 🛑 Servisleri Durdurma

```bash
# Tüm servisleri durdur
docker-compose down

# Verileri de silmek isterseniz
docker-compose down -v
```

## 📝 Notlar

- İlk başlatmada servislerin hazır olması 2-3 dakika sürebilir
- Producer bir kez çalışır ve bitirir (CSV dosyası bittiğinde)
- Spark job sürekli çalışır ve Kafka'dan yeni mesajları bekler
- HDFS checkpoint'leri `/tmp/checkpoints/` altında tutulur (container içinde)

## 🔐 Güvenlik

⚠️ **Production için**: 
- MSSQL şifresini değiştirin
- Environment variables kullanın
- Network security ayarlarını yapın

## 📚 Kaynaklar

- [Kaggle Flights Dataset](https://www.kaggle.com/datasets)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)

