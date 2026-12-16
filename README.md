# YMH421 – Büyük Veri Analitiği Dönem Projesi
## ABD Uçuş Gecikmeleri ve Havalimanı Ağı Analitiği (Ocak 2019 – Ağustos 2023)

**Ders:** YMH421 – Büyük Veri Analitiği (Ankara Üniversitesi, Yazılım Mühendisliği)  
**Ana Platform:** Apache Spark (PySpark) + Jupyter Notebook  

---

## 1. Proje Kapsamı ve Ekip İş Bölümü

| Aşama | Konu | Teknoloji | Çıktı |
| :--- | :--- | :--- | :--- |
| **Aşama 1** | Veri Ön İşleme & MapReduce | PySpark DataFrame + RDD (`map`, `flatMap`, `reduceByKey`) | `notebooks/01_preprocessing_and_mapreduce.ipynb`, `data/processed/*.parquet` |
| **Aşama 2** | Makine Öğrenmesi (15+ dk Rötar Tahmini ve Dönem Analizi) | Spark MLlib (`Pipeline`, `LogisticRegression`, `DecisionTree`, `RandomForest`, `GBT`) | `notebooks/02_mllib_delay_prediction.ipynb`, `models/temporal/best_delay_model` |
| **Aşama 3** | Gerçek Zamanlı Veri Akışı | Spark Structured Streaming + Apache Kafka | Ekip üyesi (Aşama 1 Parquet verisini replay eder) |
| **Aşama 4** | Veri Sorgulama ve Analizi | Spark SQL (`Temp View`, 5+ anlamlı sorgu) | Ekip üyesi (Aşama 1 Parquet tablolarını `JOIN` eder) |
| **Aşama 5** | Graf Tabanlı Veri İşleme | GraphFrames (`PageRank`, `Degree`, `ShortestPaths`) | Ekip üyesi (Havalimanı düğüm + rota kenar grafı) |

---

## 2. Veri Setleri

1. **US Flight Delay and Cancellation Dataset (Ocak 2019 – Ağustos 2023)** — US DOT / Bureau of Transportation Statistics (Kaggle)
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

# 4. İki ham dosyayı data/raw/ altına koyduktan sonra Jupyter ve Spark'ı doğrula
python -m src.run_notebooks --check

# 5. Sunum için JupyterLab'ı başlat
python -m src.run_notebooks --present
```

`--check` iki veri dosyasını, yerel TCP bağlantısını ve çekirdeğin Python paketlerini kontrol eder. Ardından aynı Jupyter çekirdeğinde RDD, Parquet ve küçük bir MLlib modeliyle `src/verify_env.py` denemesini çalıştırır. Proje verilerini ve kayıtlı modeli değiştirmez. Uçuş CSV'sini indirmeden önce yalnızca Spark kurulumu için `python src/verify_env.py` çalıştırılabilir.

Çekirdek kaydı eksikse veya kayıtlı Python başlatılamıyorsa komutlar önce proje içindeki `.venv` ortamını, sonra komutu çalıştıran Python'u dener. Uygun bir ortam bulunursa yalnızca o oturum için geçici çekirdek tanımlanır. Windows'ta `Unable to create process` hatası alırsanız `py -3.11 -V` ile temel Python kurulumunu kontrol edin. `WinError 10013` yerel bağlantının engellendiğini gösterir. Bu durumda Jupyter ve Spark'ın aynı bilgisayarda haberleşebildiği bir ortam gerekir.

---

## 4. Deneyi çalıştırma

Jupyter'de önce `01_preprocessing_and_mapreduce.ipynb`, sonra `02_mllib_delay_prediction.ipynb` dosyasını baştan sona çalıştırın. `--present` ile açılan JupyterLab'da yeni çekirdekler otomatik olarak sunum örneklemini kullanır. Normal Jupyter oturumunda kaynak defterlerin varsayılanı tam veridir. Aşağıdaki komutları proje kökünden çalıştırın.

```powershell
# Mevcut Parquet varsa veri üzerindeki kontroller de çalışır.
python -m unittest discover -s tests -v

# İki defteri sunum modunda çalıştırır ve raporların tutarlılığını denetler.
python -m src.run_notebooks

# Tam deneyi çalıştırır ve güncel Parquet, model ve raporları yeniler.
python -m src.run_notebooks --full
```

| Çıktı | Sunum | Tam deney |
|---|---|---|
| Ortak tablolar | `outputs/demo/processed/` | `data/processed/` |
| Model ve havalimanı listesi | `outputs/demo/models/` | `models/temporal/` |
| Grafikler ve JSON | `outputs/demo/{figures,metrics}/` | `outputs/{figures,metrics}/` |
| Komutla çalıştırılmış defterler | `outputs/demo/notebooks/` | `outputs/notebooks/` |

Jupyter çekirdeği `outputs/demo/notebooks/` klasöründe çalışıyorsa defterler otomatik olarak sunum modunu seçer. Çalışma dizinini proje köküne ayarlayan bir editör kullanıyorsanız iki defterde de ilk hücreyi çalıştırmadan önce `DEMO_MODE = True` yapın. İlk hücrede “Sunum örneklemi” ve çıktı yolu görünür.

Komut satırı çalıştırması sonunda iki defterin test kayıtları, rötar sayısı, hata matrisi ve sınıflandırma metrikleri karşılaştırılır. Modelin kimliği, parametreleri ve yeniden eğitimdeki sınıf sayıları da havalimanı listesi ve raporla eşleşmelidir.

Sunum modu uçuş anahtarının sabit bir özetiyle yaklaşık %2 örnek seçer. İlk defter CSV şemasını belirlemek için ham dosyayı yine okur. İkinci defter tek başına çalıştırılırsa hazır demo Parquet dosyasını kullanır. Bu dosya yoksa tam ML tablosundan aynı kuralla örnek alır. Sunumda model boyutları ve arama alanı küçülür, disk ve süre kıyası atlanır. Sunum sonuçlarını tam deney sonuçlarıyla birleştirmeyin.

### Canlı gösterim ve teknik sorular

[İlk defter](notebooks/01_preprocessing_and_mapreduce.ipynb) içinde §3'te filtrelerin etkisini, §4'te bir uçuşun nasıl anahtar ve kısmi toplamlara dönüştüğünü gösterin. [İkinci defter](notebooks/02_mllib_delay_prediction.ipynb) §5'te model seçimini, §6'da alternatif kararları ve §§8–9'da test sonuçlarını açıklayın. [Teknik savunma defteri](notebooks/00_asama_1_2_teknik_savunma.ipynb) tam çalıştırmaya ait soruları, ölçümleri ve model dosyalarından bağımsız hesap kontrollerini içerir. Bu ek defter modeli değiştirmez. Tam kontroller için yerel Parquet ve model klasörleri gerekir.

### Dönemler ve model seçimi

| Dönem | İşlem | Mevcut tam veri |
|---|---|---:|
| 2019–2021 | Adayların eğitimi | 1.791.628 |
| 2022 | Adayların karşılaştırılması | 667.761 |
| 2019–2022 | Seçimden sonra yeniden eğitim | 2.459.389 |
| 1 Ocak – 31 Ağustos 2023 | Nihai test | 454.413 |

Tablodaki eğitim sayıları A ve B stratejileri içindir. C, 1 Mart 2020 – 31 Aralık 2021 arasını dışarıda bırakır. B aynı aralığı ikili gösterge olarak kullanır. Her adayda havalimanı grupları, sınıf ağırlıkları ve dönüşümler yalnızca ilgili eğitim verisinden hesaplanır. `temporal_v3` protokolünde 2022 ROC-AUC, tüm adaylarda pozitif sınıf skoru `probability[1]` üzerinden hesaplanır. DT'nin ham yaprak ağırlığı ayrıca gösterilir. Her aile için tam veride üç, demoda iki ayar [arama tablosunda](src/validation.py) tanımlıdır. Eşitlikte ilk ayar korunur. Bu sürümde A stratejisi, koordinatlar, K=50 ve ters sınıf frekansı ağırlıkları seçimde sabittir.

| Rapor alanı | Yorum |
|---|---|
| `search_results`, `model_comparison`, `selected_validation` | Tüm adaylar, aile liderleri ve 2022 seçimi |
| `covid_drift_experiment`, `without_coordinates` | Aynı temel GBT ile dönem ve konum kontrolleri |
| `diagnostic`, `controls` | Seçilen ayarın eğitim ve doğrulama farkı, K=20/50/100 ve birim ağırlık |
| `diagnostic.thresholds`, `validation_f1_optimum` | 0,10–0,90 aralığında 17 eşik. F1 karşılaştırması yalnız 2022'ye ait |
| `rf_seeds`, `winner_seeds` | RF ve seçilen ağaç ailesi için 42, 73, 101. LR için ikinci liste boş |
| `test_metrics` | 2019–2022 ile yeniden eğitilen tek modelin varsayılan 0,50 kararı |

İlk satırdaki adaylar seçime girer. Diğer deneyler alternatiflerin etkisini ölçer. Uyarı eşiği ile 15 dakikalık gerçek etiket sınırı farklı kavramlardır. [Duyarlılık grafiği](outputs/figures/stage2_sensitivity.png) yanlış alarm ve rötar yakalama dengesini gösterir.

İlk deneyde 2023 sonuçları strateji seçiminde kullanılmıştı. Yeni akışta seçimden sonra tek bir model test edilir. Aynı veri daha önce incelendiği için yeni sonuçlar bağımsız bir dış doğrulama olarak sunulmamalıdır. Eski JSON ve grafikler `outputs/archive/initial/` altında korunur. Eski model ve referans `models/` kökündedir. Yeni deney için `models/temporal/` içindeki eşleşen dosyaları kullanın. Güncel test sonuçları tam çalıştırma sonunda `outputs/metrics/stage2_metrics.json` içindeki `test_metrics` alanına yazılır.

Yıllar arası karşılaştırma her yılın ilk sekiz ayını kapsar. CSV ve Parquet için önceden belirlenmiş şemalarla aynı toplulaştırma sorgusunun sonuçları kontrol edilir. Birer ısınma sonrasındaki dört süre, ortalama ve medyan JSON'a yazılır.

### 16 Aralık 2026 · temporal_v3

İlk defterin işleme kodu korundu. Kayıtlı Parquet tabloları kullanıldı. Dört RDD özetinin değerleri demo ve tam veride ayrıca kontrol edildi. İkinci defterin eğitim ve değerlendirme işlemleri PySpark 3.5.10 ve Java 17.0.12 ile yerel olarak yürütüldü. Python 3.13.2 ve IPython kullanıldı. Bu doğrulama oturumunda standart Jupyter TCP bağlantısı kurulamadığından süreçler arası yerel aktarım, gruplar halinde çalıştırılan doğrulama deneyleri ve MLlib'in JVM model okuyucusu kullanıldı. Deney süreleri aynı ortamda bile yüke göre değişebilir. Sunum bilgisayarında `--check` ile canlı çekirdek bağlantısı ayrıca sınanmalıdır.

Tam veride GBT (derinlik 6, 30 ağaç) 454.413 test seferinde ROC-AUC 0,6554, PR-AUC 0,3611 ve rötar F1 0,4209 elde etti. Kayıtlı demoda 8.975 test seferi ve LR var. Örneklem ve arama aralıkları değiştiğinden demo lideri tam deney liderinden farklı olabilir.

Kayıtlı model, Parquet tabloları, demo ve çalıştırılmış defterler Git kapsamı dışındadır. Önceki tam deney ve demo için yerel yedek `outputs/archive/before_pyspark_run/pre_v3/` altındadır.

## 5. Klasör Yapısı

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
│   └── temporal/
│       ├── best_delay_model/
│       └── top_airports.json
├── tools/                            # [Drive - Windows] Spark Parquet yazımı için Hadoop araçları
│   └── hadoop/
│       └── bin/
│           ├── winutils.exe
│           └── hadoop.dll
├── notebooks/
│   ├── 00_asama_1_2_teknik_savunma.ipynb
│   ├── 01_preprocessing_and_mapreduce.ipynb
│   └── 02_mllib_delay_prediction.ipynb
├── outputs/
│   ├── figures/                      # Rapor ve sunum için grafikler
│   └── metrics/                      # Deney ve model metrik özetleri
├── src/
│   ├── config.py                     # Merkezi yol, sütun ve dönem tanımları
│   ├── spark_utils.py                # Otomatik JDK 17 + Windows uyumlu SparkSession
│   ├── experiment.py                 # Dönemler, örnekleme, seçim ve metrikler
│   ├── validation.py                 # Adaylar, eşik eğrisi ve deney kontrolleri
│   ├── run_notebooks.py              # Sıralı çalıştırma ve çıktı kontrolleri
│   └── verify_env.py                 # Spark + Java 17 + RDD + Parquet + MLlib ortam doğrulama testi
├── DATA_CONTRACT.md                  # Ekip içi ortak Parquet şema sözleşmesi
├── requirements.txt
└── README.md
```
