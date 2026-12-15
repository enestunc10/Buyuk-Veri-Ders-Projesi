# YMH421 – Büyük Veri Analitiği Dönem Projesi
## ABD Uçuş Gecikmeleri ve Havalimanı Ağı Analitiği (2019–2023)

**Ders:** YMH421 – Büyük Veri Analitiği (Ankara Üniversitesi, Yazılım Mühendisliği)  
**Ana Platform:** Apache Spark (PySpark) + Jupyter Notebook  

---

## 1. Proje Kapsamı ve Ekip İş Bölümü

| Aşama | Konu | Teknoloji | Çıktı |
| :--- | :--- | :--- | :--- |
| **Aşama 1** | Veri Ön İşleme & MapReduce | PySpark DataFrame + RDD (`map`, `flatMap`, `reduceByKey`) | `notebooks/01_preprocessing_and_mapreduce.ipynb`, `data/processed/*.parquet` |
| **Aşama 2** | Makine Öğrenmesi (15+ dk Rötar Tahmini & Pandemi Drift Deneyi) | Spark MLlib (`Pipeline`, `LogisticRegression`, `RandomForest`, `GBT`) | `notebooks/02_mllib_delay_prediction.ipynb`, `models/best_delay_model` |
| **Aşama 3** | Gerçek Zamanlı Veri Akışı | Spark Structured Streaming + Apache Kafka | Ekip üyesi (Aşama 1 Parquet verisini replay eder) |
| **Aşama 4** | Veri Sorgulama ve Analizi | Spark SQL (`Temp View`, 5+ anlamlı sorgu) | Ekip üyesi (Aşama 1 Parquet tablolarını `JOIN` eder) |
| **Aşama 5** | Graf Tabanlı Veri İşleme | GraphFrames (`PageRank`, `Degree`, `ShortestPaths`) | Ekip üyesi (Havalimanı düğüm + rota kenar grafı) |

---

## 2. Veri Setleri

1. **US Flight Delay and Cancellation Dataset (2019–2023)** — US DOT / Bureau of Transportation Statistics (Kaggle)
   - Link: https://www.kaggle.com/datasets/patrickzel/flight-delay-and-cancellation-dataset-20192023
   - Dosya: `flights_sample_3m.csv` (3.000.000 uçuş, 32 sütun, ~614 MB / 585.7 MiB)
   - Kayıt yeri: `data/raw/flights_sample_3m.csv`
2. **OpenFlights Airports Reference Dataset** — OpenFlights (GitHub)
   - Link: https://github.com/jpatokal/openflights/blob/master/data/airports.dat
   - Dosya: `data/raw/airports.dat` (Havalimanı adı, şehir, ülke, enlem/boylam — IATA kodu üzerinden entegrasyon)

Detaylı Parquet şema sözleşmesi için [DATA_CONTRACT.md](DATA_CONTRACT.md) dosyasına bakın.

---

## 3. Ortam ve Kurulum (Tüm Ekip İçin Standart Sürümler)

Tüm aşamaların (özellikle PySpark, Structured Streaming Kafka ve GraphFrames) birbiriyle sorunsuz çalışması için önerilen sabit ortam:

- **Python:** 3.11.9
- **Java (JDK):** 17.0.12 LTS (`JAVA_HOME` otomatik olarak `src/spark_utils.py` tarafından JDK 17'ye yönlendirilir)
- **Apache Spark / PySpark:** 3.5.10 (NumPy 1.26.4, Pandas 2.3.3, PyArrow 19.0.1, JupyterLab 4.6.7)
- **Windows Notu:** Yerel Windows kurulumunda Spark Parquet yazımı için Hadoop 3.3.6 `winutils.exe` ve `hadoop.dll` dosyaları `tools/hadoop/bin/` altına yerleştirilir (`src/spark_utils.py` tarafından otomatik `HADOOP_HOME` olarak bağlanır). `tools/hadoop/` klasörü `.gitignore` içinde yer aldığından yeni bir Windows kurulumunda ilgili iki dosya [cdarlint/winutils](https://github.com/cdarlint/winutils) (`hadoop-3.3.6/bin/`) deposundan indirilip `tools/hadoop/bin/` dizinine kopyalanmalıdır.

### Kurulum Adımları (Windows PowerShell)

```powershell
# 1. Python 3.11 sanal ortamı oluştur ve etkinleştir
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Bağımlılıkları kur
pip install -r requirements.txt

# 3. Jupyter kernel olarak kaydet
python -m ipykernel install --user --name ymh421-spark --display-name "Python 3.11 (YMH421 Spark)"

# 4. Ortamı uçtan uca doğrula (Spark + Java 17 + RDD + Parquet + MLlib)
python src/verify_env.py

# 5. Jupyter Notebook'u başlat
jupyter notebook
```

---

## 4. Klasör Yapısı

Repoyu `git clone` ettikten sonra Drive üzerinden paylaşılan büyük dosyalar (`data/processed/`, `models/`, Windows için `tools/`) aşağıdaki yerlere yerleştirilmelidir:

```text
.
├── data/
│   ├── raw/
│   │   ├── airports.dat              # GitHub'dan gelir (1,1 MB)
│   │   └── flights_sample_3m.csv     # [Opsiyonel - Kaggle] Sadece Aşama 1'i yeniden çalıştırmak için
│   └── processed/                    # [Drive] Aşama 3, 4 ve 5 için ortak Parquet tabloları
│       ├── flights_clean.parquet/
│       ├── flights_ml.parquet/
│       ├── airports.parquet/
│       └── airlines.parquet/
├── models/                           # [Drive] Aşama 2 eğitilmiş Spark MLlib modeli
│   ├── best_delay_model/
│   └── top_airports.json
├── tools/                            # [Drive - Windows] Spark Parquet yazımı için Hadoop araçları
│   └── hadoop/
│       └── bin/
│           ├── winutils.exe
│           └── hadoop.dll
├── notebooks/
│   ├── 01_preprocessing_and_mapreduce.ipynb
│   └── 02_mllib_delay_prediction.ipynb
├── outputs/
│   ├── figures/                      # Rapor ve sunum için grafikler
│   └── metrics/                      # Deney ve model metrik özetleri
├── src/
│   ├── config.py                     # Merkezi yol, sütun ve dönem tanımları
│   ├── spark_utils.py                # Otomatik JDK 17 + Windows uyumlu SparkSession
│   └── verify_env.py                 # Spark + Java 17 + RDD + Parquet + MLlib ortam doğrulama testi
├── DATA_CONTRACT.md                  # Ekip içi ortak Parquet şema sözleşmesi
├── requirements.txt
└── README.md
```
