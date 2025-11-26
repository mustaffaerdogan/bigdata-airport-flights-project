# 📋 Proje Dosya Kontrol Listesi

Bu dosya, projenin çalışması için **GEREKLİ** tüm dosyaları listeler.
Git clone/pull yaptıktan sonra bu dosyaları kontrol edin!

## ✅ Mutlaka Olması Gereken Dosyalar

### 🔧 Yapılandırma Dosyaları
- [ ] `docker-compose.yml` - Tüm servislerin tanımı
- [ ] `.gitignore` - Git ignore kuralları
- [ ] `README.md` - Proje dokümantasyonu

### 🐍 Python Producer
- [ ] `producer/Dockerfile`
- [ ] `producer/producer.py`
- [ ] `producer/requirements.txt`

### ⚡ Spark Job
- [ ] `spark-job/Dockerfile`
- [ ] `spark-job/spark_stream.py`

### 📊 SQL Scripts
- [ ] `sql/init_tables.sql`

### 📦 JAR Dependencies
- [ ] `jars/mssql-jdbc.jar` (755 KB) - MSSQL JDBC driver

### 📁 Veri Dosyaları
- [ ] `data/flights.csv` (42.8 MB) - Kaggle'dan indirmeniz gerekir

## 📂 Klasör Yapısı (Boş da olabilir)

Bu klasörler Docker tarafından otomatik oluşturulacak:
- `hdfs/namenode-data/` - HDFS namenode verileri (runtime)
- `hdfs/datanode-data/` - HDFS datanode verileri (runtime)

## 🚫 ASLA Commit Edilmemesi Gerekenler

❌ `hdfs/namenode-data/*` içindeki dosyalar
❌ `hdfs/datanode-data/*` içindeki dosyalar
❌ `__pycache__/` klasörleri
❌ `.env` dosyaları
❌ Log dosyaları (*.log)
❌ Docker volumes

## 🔍 Kontrol Komutu

Windows PowerShell:
```powershell
# Gerekli dosyaların varlığını kontrol et
Test-Path "docker-compose.yml"
Test-Path "producer/producer.py"
Test-Path "spark-job/spark_stream.py"
Test-Path "sql/init_tables.sql"
Test-Path "jars/mssql-jdbc.jar"
```

Linux/Mac:
```bash
# Gerekli dosyaların varlığını kontrol et
ls docker-compose.yml producer/producer.py spark-job/spark_stream.py sql/init_tables.sql jars/mssql-jdbc.jar
```

## 📥 Eksik Dosyaları İndirme

### JDBC Driver (mssql-jdbc.jar)
```powershell
# Windows
cd jars
Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre8/mssql-jdbc-12.4.2.jre8.jar" -OutFile "mssql-jdbc.jar"
```

```bash
# Linux/Mac
cd jars
curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre8/mssql-jdbc-12.4.2.jre8.jar
```

### Kaggle Dataset (flights.csv)
1. Kaggle'a giriş yapın: https://www.kaggle.com/datasets/usdot/flight-delays
2. Dataset'i indirin
3. `flights.csv` dosyasını `data/` klasörüne kopyalayın

## ⚠️ Yaygın Hatalar

### "JDBC driver not found"
➡️ `jars/mssql-jdbc.jar` dosyası eksik. Yukarıdaki komutla indirin.

### "flights.csv not found"
➡️ `data/flights.csv` dosyası eksik. Kaggle'dan indirin.

### "docker-compose.yml not found"
➡️ Proje dizininde değilsiniz veya dosya commit edilmemiş.

### "Container'lar başlamıyor"
➡️ Dockerfile'lar veya Python script'leri eksik olabilir.

## 🔄 Git Pull Sonrası Kontrol

```bash
git pull origin main

# Dosyaları kontrol et
git status

# Eksik dosyaları görmek için
git ls-files
```

## 📞 Yardım

Eğer dosyalar eksikse:
1. Bu checklist'i kontrol edin
2. Git'te dosyaların ignore edilip edilmediğini kontrol edin
3. `.gitignore` dosyasını inceleyin
4. Gerekirse bu README'deki indirme talimatlarını kullanın

