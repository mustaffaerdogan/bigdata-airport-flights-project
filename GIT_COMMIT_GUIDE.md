# 🔀 Git Commit Rehberi

## ✅ MUTLAKA Commit Edilmesi Gereken Dosyalar

### 1. Ana Yapılandırma Dosyaları
```bash
git add docker-compose.yml
git add .gitignore
git add README.md
git add PROJECT_FILES_CHECKLIST.md
git add GIT_COMMIT_GUIDE.md
```

### 2. Producer (Python)
```bash
git add producer/Dockerfile
git add producer/producer.py
git add producer/requirements.txt
```

### 3. Spark Job
```bash
git add spark-job/Dockerfile
git add spark-job/spark_stream.py
```

### 4. SQL Scripts
```bash
git add sql/init_tables.sql
```

### 5. JDBC Driver (ÖNEMLİ!)
```bash
git add jars/mssql-jdbc.jar
```

### 6. Klasör Yapısı
```bash
git add data/.gitkeep
git add hdfs/.gitkeep
git add hdfs/namenode-data/.gitkeep
git add hdfs/datanode-data/.gitkeep
```

## ⚠️ ASLA Commit Edilmemesi Gerekenler

❌ `data/flights.csv` (42.8 MB - çok büyük, Kaggle'dan indirilmeli)
❌ `hdfs/namenode-data/*` içindeki dosyalar (runtime data)
❌ `hdfs/datanode-data/*` içindeki dosyalar (runtime data)
❌ `__pycache__/` klasörleri
❌ `*.pyc`, `*.pyo` dosyaları
❌ `.env` dosyaları
❌ Log dosyaları (*.log)
❌ Docker volumes

## 🚀 Hızlı Commit Komutu

Tüm önemli dosyaları tek seferde eklemek için:

```bash
# Ana dizine geçin
cd bigdata-airport-flights-project

# Tüm önemli dosyaları ekle
git add docker-compose.yml .gitignore README.md PROJECT_FILES_CHECKLIST.md GIT_COMMIT_GUIDE.md
git add producer/ spark-job/ sql/
git add jars/mssql-jdbc.jar
git add data/.gitkeep hdfs/.gitkeep
git add hdfs/namenode-data/.gitkeep hdfs/datanode-data/.gitkeep

# Commit et
git commit -m "feat: Complete big data pipeline with Kafka, Spark, Hadoop, and MSSQL

- Added real-time streaming with Kafka
- Implemented Spark streaming analytics
- HDFS Parquet storage for data lake
- MSSQL for SQL analytics
- Airport performance aggregations
- Complete Docker orchestration"

# Push et
git push origin main
```

## 📥 Proje Klonladıktan Sonra

Başka biri projeyi klonladığında yapması gerekenler:

```bash
# 1. Projeyi klonla
git clone <repository-url>
cd bigdata-airport-flights-project

# 2. JDBC Driver'ı kontrol et (yoksa indir)
# Windows:
cd jars
Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre8/mssql-jdbc-12.4.2.jre8.jar" -OutFile "mssql-jdbc.jar"
cd ..

# Linux/Mac:
# cd jars && curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre8/mssql-jdbc-12.4.2.jre8.jar && cd ..

# 3. flights.csv dosyasını Kaggle'dan indirip data/ klasörüne koy
# https://www.kaggle.com/datasets/usdot/flight-delays

# 4. Docker container'ları başlat
docker-compose up -d
```

## 🔍 Dosya Boyutları Kontrol

```bash
# Büyük dosyaları bul (>1MB)
git ls-files | xargs ls -lh | awk '$5 ~ /M/ {print $9, $5}'

# veya PowerShell'de
Get-ChildItem -Recurse -File | Where-Object {$_.Length -gt 1MB} | Select-Object FullName, @{Name="Size(MB)";Expression={[math]::Round($_.Length/1MB,2)}}
```

## ⚙️ .gitignore Ayarları

Projedeki `.gitignore` dosyası şunları ignore eder:

✅ **İgnore Edilenler (Doğru):**
- Runtime data (HDFS, logs, etc.)
- Python cache (`__pycache__/`)
- Environment files (`.env`)
- IDE ayarları (`.vscode/`, `.idea/`)
- Büyük CSV dosyası (`data/flights.csv`)

✅ **İgnore EDİLMEYENLER (Commit Edilmeli):**
- Kod dosyaları (`*.py`)
- Dockerfile'lar
- docker-compose.yml
- SQL scripts
- JDBC driver (`jars/mssql-jdbc.jar`)
- Klasör yapısı (`.gitkeep` dosyaları)

## 🆘 Sorun Giderme

### "Git ignore etmiyor" Hatası

Eğer dosya zaten tracked ise:
```bash
git rm --cached <dosya-adi>
git commit -m "Remove tracked file from git"
```

### "Dosyalar eksik" Hatası

```bash
# Tüm tracked dosyaları listele
git ls-files

# Eksik dosyaları görmek için
git status
```

### Git Cache Temizleme

```bash
git rm -r --cached .
git add .
git commit -m "Fix .gitignore"
```

## 📊 Git İstatistikleri

Proje dosya sayısı ve boyutunu görmek için:

```bash
# Tracked dosya sayısı
git ls-files | wc -l

# Repository boyutu
git count-objects -vH
```

## ✨ İyi Pratikler

1. ✅ Büyük dosyaları (>50MB) commit etmeyin
2. ✅ `.gitignore`'u projenin başında düzenleyin
3. ✅ Hassas bilgileri (şifreler, API keys) commit etmeyin
4. ✅ README'de dosya indirme talimatlarını belirtin
5. ✅ Düzenli commit mesajları yazın
6. ✅ `.gitkeep` ile boş klasör yapısını koruyun

## 🎓 Ödev İçin Özel Notlar

✅ **Commit edilmeli:**
- Tüm kod dosyaları
- Dockerfile ve docker-compose.yml
- JDBC driver (JAR dosyası)
- README ve dokümantasyon

❌ **Commit edilmemeli:**
- flights.csv (çok büyük - README'de link verin)
- HDFS runtime verileri
- Log dosyaları
- Docker volumes

🎯 **Önerilen commit mesajı:**
```bash
git commit -m "feat: Airport flights big data pipeline

Technologies:
- Apache Kafka (streaming)
- Apache Spark (processing + analytics)
- Hadoop HDFS (distributed storage)
- MSSQL (SQL analytics)
- Zookeeper (coordination)

Features:
- Real-time streaming
- Airport performance analytics
- Parquet data lake
- SQL aggregations"
```

