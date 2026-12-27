# YMH421 – Büyük Veri Analitiği Dönem Projesi
## ABD Uçuş Gecikmeleri ve Havalimanı Ağı Analitiği (Ocak 2019 – Ağustos 2023)

**Ders:** YMH421 – Büyük Veri Analitiği (Ankara Üniversitesi, Yazılım Mühendisliği)  
**Ana Platform:** Apache Spark (PySpark) + Jupyter Notebook  

![Canlı harita: 11 Ocak 2023'te rötarın ülkeye yayılması](docs/asama3/rotar_haritasi_20sn.gif)

Aşama 3'ün canlı haritası, uçuşların durdurulduğu 11 Ocak 2023 günü. 20 saniyelik kayıt yaklaşık 3 kat hızlandırıldı ([video hali](docs/asama3/rotar_haritasi_20sn.mp4)).

---

## Yeni bir bilgisayarda kurulum

Windows ve [Python 3.11](https://www.python.org/downloads/release/python-3119/) gerekir. 2. ve 3. adımlar internet ister.

1. Depoyu indirin. Klasörün yolunda Türkçe harf olmasın (örneğin `C:\proje`), yoksa Spark açılmayabilir.
2. `Ilk_Kurulum.bat` dosyasına çift tıklayın. Python ortamını ve paketleri kurar.
3. Proje klasöründe PowerShell açıp aşağıdaki komutu çalıştırın. Java 17, Kafka ve Windows için gereken Hadoop dosyalarını indirir (yaklaşık 320 MB). Bilgisayardaki diğer Java sürümlerini değiştirmez.

   ```powershell
   .\.venv\Scripts\python.exe -m src.streaming.setup_env
   ```

   Windows kullanıcı adınızda Türkçe harf varsa bu komuttan önce `setx YMH421_HOME C:\ymh421` yazın ve PowerShell'i kapatıp yeniden açın. Dosyalar böylece `C:\ymh421` klasörüne iner. Java'nın yolunda Türkçe harf olursa 04 ve 05 açılmaz.

4. [Kaggle'dan](https://www.kaggle.com/datasets/patrickzel/flight-delay-and-cancellation-dataset-2019-2023) `flights_sample_3m.csv` dosyasını indirip `data/raw/` klasörüne koyun.
5. `Jupyter_Baslat.bat` ile Jupyter'i açın. `notebooks/` klasöründeki 01, 02, 03, 04 ve 05 numaralı defterleri bu sırayla çalıştırın. Defterler birbirinin ürettiği dosyaları okur, biri bitmeden diğerini başlatmayın.

01 ve 02 tam veriyle toplam yaklaşık 20 dakika sürer. 03 canlı gösterimdir, hücrelerini defterdeki açıklamalara göre tek tek çalıştırın. Yalnız 03'ü görmek için 4. adım gerekmez.

**Google Colab desteklenmez.** Proje Python 3.11 ve Java 17 ile çalışır, Colab'da ise Python 3.13 ve Java 21 vardır (Aralık 2026). Defterler `src/` klasöründeki kodu da kullanır, Colab ise yalnız defterin kendisini açar. 03'ün haritası yalnız defterin çalıştığı bilgisayarda açılır.

Kayıtlı sonuçları görmek için kurulum gerekmez, defterleri GitHub'da açmak yeterlidir.

## Çalıştırma

- **Çevrimdışı ekran** için [demo/index.html](demo/index.html) dosyasını tarayıcıda açın. Aynı klasördeki `data.js` ve `app.js` dosyaları gereklidir. Kurulum gerekmez. SQL ve graf tablolarının özetleri, yönlü rota arama, 11 Ocak 2023 kalkışlarının tekrarı ve ayrı bir MLlib karar ağacının test sonuçları yer alır. Tekrar, Kafka bağlantısı kurmaz.
- **Spark ile tam çalışma** için Windows'ta `tam_analiz.bat` çalıştırın. Python 3.11 veya uv, ilk kurulum için internet ve aşağıdaki Kaggle CSV dosyası gerekir. Betik proje ortamını kurar, 01 ve 02'yi tam veriyle çalıştırır, 04 ve 05'i ayrı çekirdeklerde yürütür, dokuz tabloyu denetler, ekran verisini yeniler ve akış modelini eğitir. En son açılan 03 defterini sırayla çalıştırarak Kafka akışını başlatın. Tam çalışma üretilmiş tabloları ve modelleri yeniler.
- **Sunum** için `sunum.bat` hazır Spark ortamında JupyterLab'ı, ortam eksikse çevrimdışı ekranı açar.
- **Doğrulama** için `python tools/verify_results.py`, `python -m unittest discover -s tests` ve Node.js ile `node tests/demo.test.cjs` kullanılabilir. SQL ve graf için `python -m src.run_notebooks --analytics` komutundan önce tam Aşama 1 çıktıları gerekir.

Çevrimdışı ekranı yenilemek için tam tablolar oluştuktan sonra önce `python -m src.check_mllib`, ardından `python -m src.build_demo` çalıştırın.

### Sonuçların kapsamı

Proje hedefi `ARR_DELAY > 15`. 2.913.802 ölçümden 515.289'u pozitiftir. Tam 15 dakika olan 18.574 uçuş negatiftir. Kritik kalkış alarmı `DEP_DELAY > 60`. Kayan pencere 60 dakika, adım 15 dakikadır.

**Güncel sonuçlar** Modeller, ölçümler, grafikler ve 00 numaralı savunma notları 22 Aralık 2026'da bu sınırla yeniden üretildi. Yalnız `16 Aralık 2026` bölümü ve `outputs/archive/` eski ≥15 dk etiketine aittir. Modelin sınırı `top_airports.json` dosyasındaki `delay_rule` alanında yazar. `models/` klasörünüzde eski veya eşi eksik bir model varsa canlı gösterim depodaki güncel çifti (`data/sunum`) kullanır. Tam çalıştırmanın defterleri `outputs/notebooks/` altına yazılır.

## 1. Proje Kapsamı ve Ekip İş Bölümü

| Aşama | Konu | Teknoloji | Çıktı |
| :--- | :--- | :--- | :--- |
| **Aşama 1** | Veri Ön İşleme & MapReduce | PySpark DataFrame + RDD (`map`, `flatMap`, `reduceByKey`) | `notebooks/01_preprocessing_and_mapreduce.ipynb`, `data/processed/*.parquet` |
| **Aşama 2** | Makine Öğrenmesi (15 dakikayı aşan Rötar Tahmini ve Dönem Analizi) | Spark MLlib (`Pipeline`, `LogisticRegression`, `DecisionTree`, `RandomForest`, `GBT`) | `notebooks/02_mllib_delay_prediction.ipynb`, `models/temporal/best_delay_model` |
| **Aşama 3** | Gerçek Zamanlı Veri Akışı: Rötar Salgını | Spark Structured Streaming + Apache Kafka | `notebooks/03_structured_streaming_rotar_salgini.ipynb` (kısa sunum), `notebooks/03b_rotar_salgini_ayrintilar.ipynb`, `models/streaming/`, `data/processed/stream_*.parquet` |
| **Aşama 4** | Veri Sorgulama ve Analizi | Spark SQL (`Temp View`, 5+ anlamlı sorgu) | `notebooks/04_spark_sql.ipynb` ve `outputs/04/` |
| **Aşama 5** | Graf Tabanlı Veri İşleme | GraphFrames (`PageRank`, `Degree`, `ShortestPaths`) | `notebooks/05_graphframes.ipynb` ve `outputs/05/` |

---

## 2. Veri Setleri

1. **US Flight Delay and Cancellation Dataset (Ocak 2019 – Ağustos 2023)** — US DOT / Bureau of Transportation Statistics (Kaggle)
   - Link: https://www.kaggle.com/datasets/patrickzel/flight-delay-and-cancellation-dataset-2019-2023
   - Dosya: `flights_sample_3m.csv` (3.000.000 uçuş, 32 sütun, ~614 MB / 585.7 MiB)
   - Kayıt yeri: `data/raw/flights_sample_3m.csv`
2. **OpenFlights Airports Reference Dataset** — OpenFlights (GitHub)
   - Link: https://github.com/jpatokal/openflights/blob/master/data/airports.dat
   - Dosya: `data/raw/airports.dat` (Havalimanı adı, şehir, ülke, enlem/boylam — IATA kodu üzerinden entegrasyon)

3. **OpenFlights havayolları** için [kaynak dosyadan](https://github.com/jpatokal/openflights/blob/master/data/airlines.dat) veri setindeki 18 IATA koduna karşılık gelen satırlar `data/raw/airlines.dat` içine alındı. Git blob kimliği `56ae32b2cb1a29db06745d2f650625a706057c47`. OpenFlights verisi [ODbL](https://opendatacommons.org/licenses/odbl/1-0/) kapsamındadır. Bazı IATA kodları tarih boyunca farklı taşıyıcılara tahsis edildiği için rapor adları BTS ve DOT kayıtlarına dayanır.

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

# 4. Üç ham dosyayı data/raw/ altına koyduktan sonra Jupyter ve Spark'ı doğrula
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

[İlk defter](notebooks/01_preprocessing_and_mapreduce.ipynb) içinde §3'te filtrelerin etkisini, §4'te bir uçuşun nasıl anahtar ve kısmi toplamlara dönüştüğünü gösterin. [İkinci defter](notebooks/02_mllib_delay_prediction.ipynb) §5'te model seçimini, §6'da alternatif kararları ve §§8–9'da test sonuçlarını açıklayın.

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

### 22 Aralık 2026 · 15 dakikadan fazla sınırıyla yeniden eğitim

Etiket `ARR_DELAY > 15` olunca 01 ve 02 numaralı defterler tam veriyle, ardından Aşama 3'ün modeli ve bütün ölçümleri yeniden üretildi (`python -m src.run_notebooks --full`, `python -m src.streaming.train`). Ortam: PySpark 3.5.10, Java 17, Python 3.11.9 ve standart Jupyter çekirdeği.

| 454.413 test seferi | Eski etiket, GBT 6×30 | Yeni etiket, GBT 4×30 |
|---|---:|---:|
| Rötar oranı | %23,03 | %22,29 |
| ROC-AUC | 0,6554 | 0,6513 |
| PR-AUC | 0,3611 | 0,3469 |
| Rötar F1 | 0,4209 | 0,4109 |

2022 seçiminde 4×30 ve 6×30 (derinlik × ağaç sayısı) neredeyse berabere kaldı: 0,645397 ve 0,645390. Kural en yüksek doğrulama puanını seçtiği için 4×30 alındı, 2023 sonucuna bakılarak değiştirilmedi. Eski 6×30 modelinin kayıtlı tahminleri yeni etiketle ölçülünce ROC-AUC 0,6563 çıkıyor. Yani puandaki düşüş etiketten değil, seçilen ayardan geliyor.

### 16 Aralık 2026 · temporal_v3 (eski ≥15 dk etiketi)

İlk defterin işleme kodu korundu. Kayıtlı Parquet tabloları kullanıldı. Dört RDD özetinin değerleri demo ve tam veride ayrıca kontrol edildi. İkinci defterin eğitim ve değerlendirme işlemleri PySpark 3.5.10 ve Java 17.0.12 ile yerel olarak yürütüldü. Python 3.13.2 ve IPython kullanıldı. Bu doğrulama oturumunda standart Jupyter TCP bağlantısı kurulamadığından süreçler arası yerel aktarım, gruplar halinde çalıştırılan doğrulama deneyleri ve MLlib'in JVM model okuyucusu kullanıldı. Deney süreleri aynı ortamda bile yüke göre değişebilir. Sunum bilgisayarında `--check` ile canlı çekirdek bağlantısı ayrıca sınanmalıdır.

Tam veride GBT (derinlik 6, 30 ağaç) 454.413 test seferinde ROC-AUC 0,6554, PR-AUC 0,3611 ve rötar F1 0,4209 elde etti. Kayıtlı demoda 8.975 test seferi ve LR var. Örneklem ve arama aralıkları değiştiğinden demo lideri tam deney liderinden farklı olabilir.

Kayıtlı model, Parquet tabloları, demo ve çalıştırılmış defterler Git kapsamı dışındadır. Önceki tam deney ve demo için yerel yedek `outputs/archive/before_pyspark_run/pre_v3/` altındadır.

## 5. Aşama 3 · Rötar Salgını

Uçak rötarlarını canlı izleyen bir sistem. Kriz çıkınca rötarın nereden başladığını da bulur.

1. **Python** 2023'ün gerçek uçuşlarını yaşandığı sırayla gönderir.
2. **Kafka** mesajları sıraya koyar. Spark dursa bile hiçbiri kaybolmaz.
3. **Spark** her havalimanının rötarını 15 dakikada bir hesaplar.
4. **Harita** rötarın çok olduğu yeri kızartır ve alarm verir.

İki algoritma var. Uçuşun gecikip gecikmeyeceğini **lojistik regresyon**, rötarın en çok nerede toplandığını **tarama istatistiği** söyler.

![Canlı harita, 11 Ocak 2023: Amerika'da uçuşların durdurulduğu gün](outputs/figures/stage3_sade.jpg)

Sunum [kısa defterden](notebooks/03_structured_streaming_rotar_salgini.ipynb) yapılır. Formüller, sınavlar ve çökme deneyi [ayrıntı defterindedir](notebooks/03b_rotar_salgini_ayrintilar.ipynb). Haritadaki **Ayrıntılar** düğmesi bütün göstergeleri açar.

### Ayrıntılar

Gerçek 2023 uçuşları olay sırasıyla Kafka'ya yayımlanır. Spark Structured Streaming her havalimanının, şirketin ve ülkenin **ateşini** (gözlenen / beklenen rötar) ve **R sayısını** 15 dakikada bir hesaplar. Her uçuş, kalkışından bir saat önceki canlı bilgi ile Aşama 2'nin donmuş modeli birleştirilerek puanlanır. Kriz çıkınca sistem kaynağını (**sıfırıncı hasta**) arar, akışın kendisi bozulursa kök nedenini söyler.

```text
BTS 2023 ──► üretici ──► Kafka ──► Spark Structured Streaming ──► Kafka · Parquet · canlı pano
             sanal saat   4 bölüm   gözcü · pencere · motor · karne
```

![Canlı pano: 11 Ocak 2023, 18:00 UTC. Gri bant FAA'nın durdurma emri, kırmızı havalimanları beklenenin en az üç katı rötarlı](outputs/figures/stage3_dashboard.jpg)

| Ocak–Ağustos 2023, 454.413 uçuş, kalkıştan 60 dk önceki bilgiyle | Donmuş model | Canlı model |
|---|---:|---:|
| ROC-AUC | 0,6513 | **0,7109** |
| PR-AUC | 0,3469 | **0,4419** |
| Aynı sayıda alarmla (221.253) yakalanan rötar | %65,4 | **%71,5** |
| En riskli %10'da gerçek rötar oranı | %42,5 | **%54,9** |

11 Ocak 2023 FAA NOTAM arızasında salgın alarmı 11:40 UTC'de, ülke çapında durdurma emrinden 50 dakika önce çaldı. 18 Nisan 2023 Southwest arızasında şirket alarmı, FAA duyurusundan 41 dakika önce geldi. Aynı alarm bütçesiyle ayarlanan sıradan gecikme alarmı 11 Ocak'ta ancak 15:10 UTC'de çaldı. Sayılar akışın yazdığı dosyalardan hesaplanır ([ölçümler](outputs/metrics/stage3_metrics.json)).

### Sıfırıncı hasta: kök neden teşhisi

Alarm "salgın var" der, teşhis **nereden çıktığını** söyler. İki hastaya bakılır.

- **Uçuş ağı.** Salgın odağını bulmakta kullanılan *tarama istatistiği* (Kulldorff, 1997) her dilimde bütün havalimanı çevrelerini ve şirketleri dener. Odak bir bölge, bir şirket veya bütün ülke olabilir.
- **Akışın kendisi.** Doktor, Kafka–Spark hattında sekiz aday nedeni denetler ve kaynağa en yakın bozuk halkayı suçlar. Üç adımı (belirti, aday nedenler, karar) AutoDiagn'dan (Demirbaga ve ark., 2022) esinlenir, fikri Hadoop görevlerinden canlı akışa taşır.

Panodaki düğmelerle çalışan akışa canlı arıza verilebilir veya haritada seçilen yerde kurgusal bir fırtına çıkarılabilir. Sistem hangisinin seçildiğini bilmez.

![Deney masası: haritada Dallas'ta kurgusal fırtına (gri), sistemin bulduğu odak (halka) ve aynı anda verilen disk arızasının teşhisi](outputs/figures/stage3_lab.jpg)

| Sınav | Sonuç |
|---|---|
| Haberlere geçmiş 14 olay. Liste ve doğru yanıtlar algoritmadan önce yazıldı | **12 doğru**. Yalnız en ateşli varlığa bakan basit kural 11 |
| 2023'e rastgele yerleştirilen 750 kurgusal kriz, ilk üç saatte kaynağı bulunanlar | Ülke çapında %88, 400 km'lik fırtına %81, tek şirket %60 |
| İki günün canlı akışına rastgele sırayla verilen 20 arıza | **20 doğru**, ortanca 3,6 saniyede. Tahminlerin hiçbiri değişmedi (en büyük fark 5·10⁻¹⁶) |
| Yalnız yığın süresine bakan sıradan izleme, aynı 20 arıza | 4 arızada yavaşlama görürdü, nedenini söyleyemezdi |

11 Ocak'ta "sorun ülke çapında" teşhisi alarmla aynı anda, durdurma emrinden 50 dakika önce kesinleşti. 18 Nisan'da kaynağın Southwest olduğu, FAA duyurusundan 26 dakika önce belli oldu.

Teşhis bir ilişkidir, kanıtlanmış neden değildir. Doktorun kuralları 23 Mayıs 2023'te ayarlandı, sınav başka iki günde yapıldı. Arızalar bilinen beş türdendi, gerçek arızalar daha karışık olabilir. Arıza verilmediği hâlde bir kez "Spark ilerlemiyor" dedi. O sırada bilgisayar pildeydi ve Spark gerçekten 12 saniye durmuştu. Ayrıntılar: [ayrıntı defteri](notebooks/03b_rotar_salgini_ayrintilar.ipynb) §8, [ölçümler](outputs/metrics/stage3_diagnosis.json).

### Kurulum ve sunum

Canlı gösterim için Drive gerekmez. Üç senaryonun uçuşları ve iki model depoyla gelir (`data/sunum`, 1,2 MB). Yeni bir bilgisayarda sıra: bölüm 3'teki sanal ortam ve paketler, ardından aşağıdaki iki komut. İlki internet ister (yaklaşık 320 MB), sunum internetsiz çalışır. Drive'daki `data/processed` ve `models` klasörleri varsa onlar kullanılır. İki model birlikte eğitilmemişse veya eski rötar sınırına aitse yerlerini paketteki çifte bırakır.

```powershell
# Java 17, Kafka, Spark-Kafka bağlayıcısı ve Windows dosyalarını kurar, denetler (yönetici izni ve Docker gerekmez)
python -m src.streaming.setup_env

# Denetler ve sunum defterini açar. Aynı işi sunum.bat dosyasına çift tıklamak da yapar. Ham CSV gerekmez
python -m src.streaming.setup_env --present
```

Programlar ve çalışma dosyaları `%USERPROFILE%\ymh421` altında durur, yer `YMH421_HOME` ile değiştirilebilir. İçindeki `kosular` klasörü istendiğinde silinebilir. Kafka sırayla açık olan sunucu, Docker (`docker compose up -d`) ve Docker'sız kurulumda aranır. 9092 portu doluysa `YMH421_KAFKA=127.0.0.1:9192` tanımlayın.

| Komut | İş |
|---|---|
| `python -m src.streaming.live` | Defter olmadan canlı koşu ve pano. `--scenario southwest` ikinci kriz gününü, `--scenario sakin` deney için sakin bir günü açar |
| `python -m src.streaming.broker stop` | Arka planda açık kalan Kafka'yı kapatır |
| `python -m src.streaming.experiments` | Kusur, yığın boyu ve çökme deneyi (yaklaşık 3 dk) |
| `python -m src.streaming.live --scenario 2023 --speed max --watermark 2880 --max-offsets 60000 --clock-every 5 --no-dashboard --queries gozcu,motor,karne --run-id tam-2023` | Sekiz ayın tamamı |
| `python -m src.streaming.evaluate tam-2023` | Koşunun ölçümleri ve ortak Parquet tabloları |
| `python -m src.streaming.diagnosis krizler` ve `arizalar` | Teşhis sınavları (yaklaşık 1 ve 11 dk) |
| `python -m src.streaming.train` ve `python -m src.streaming.studies` | Modelin ve ek ölçümlerin yeniden üretilmesi |
| `python -m src.streaming.pack` | Sunum paketini tam dosyalardan yeniler |
| `python -m unittest discover -s tests -p "test_streaming_*.py"` | Aşama 3 testleri. Uçtan uca olanlar yalnız Kafka açıkken çalışır |

### Windows'ta karşılaşılan sorunlar

- **Türkçe "İ".** Java, `classic` kelimesini Türkçe Windows'ta `CLASSİC` diye büyütür ve Kafka açılmaz. JVM dili İngilizceye sabitlenir.
- **Klasör adında Türkçe harf.** Proje `Masaüstü` altındaysa veya kullanıcı adı Türkçe harf içeriyorsa Spark `Java gateway process exited` diyerek açılmıyor, Kafka da verisini yanlış adlı bir klasöre yazıyordu. Java başlatma komutunu 1254, Windows konsolu 857 kod sayfasıyla okuyor. Canlı koşu ikisini de düzeltir (`src/streaming/paths.py`). Aşama 1–2 defterleri `sunum.bat` ile açılınca aynı düzeltmeden yararlanır.
- **Python işçileri.** Spark, Windows'ta her görev için yeni bir Python süreci açar. `applyInPandasWithState` ile bir yığın 12–16 sn sürüyordu, yerleşik pencere işlemleriyle 1–2 sn.
- **Kontrol noktası.** Varsayılan dosya yöneticisi her yazımda `winutils` çalıştırır. `FileSystemBasedCheckpointFileManager` bu gecikmeyi kaldırır. Kontrol noktası OneDrive klasörüne konmaz.
- **Kafka konuları silinmez.** Windows'ta konu silmek Kafka'yı durdurur. Her koşu yeni konu adı kullanır.
- **Pil.** Windows 11, pildeyken arka plan süreçlerini kısar. Ölçümde işlemci 3,3 GHz yerine 1,5 GHz'de kaldı ve akış geriye düştü. Canlı koşu yalnız kendi süreçlerini bu kısıtlamadan çıkarır (`src/streaming/power.py`), sistem ayarı değişmez. Yine de sunumda fişe takın.

[Tasarım ve ön deneyler](docs/asama3/tasarim.md) · [Teknik savunma](notebooks/00_asama_3_teknik_savunma.ipynb) · [Veri sözleşmesi](DATA_CONTRACT.md)

---

## 6. Klasör Yapısı

Repoyu `git clone` ettikten sonra Drive üzerinden paylaşılan büyük dosyalar (`data/processed/`, `models/`, Windows için `tools/`) aşağıdaki yerlere yerleştirilmelidir:

```text
.
├── data/
│   ├── raw/
│   │   ├── airports.dat              # GitHub'dan gelir (1,1 MB)
│   │   └── flights_sample_3m.csv     # [Opsiyonel - Kaggle] Sadece Aşama 1'i yeniden çalıştırmak için
│   ├── sunum/                        # GitHub'dan gelir (1,2 MB): Aşama 3'ün canlı gösterimi için küçük paket
│   └── processed/                    # [Drive] Aşama 3, 4 ve 5 için ortak Parquet tabloları
│       ├── flights_clean.parquet/
│       ├── flights_ml.parquet/
│       ├── airports.parquet/
│       ├── airlines.parquet/
│       ├── stream_predictions.parquet/   # Aşama 3 tahminleri
│       └── stream_pulse.parquet/         # Aşama 3 salgın nabzı
├── models/                           # [Drive] Aşama 2 eğitilmiş Spark MLlib modeli
│   ├── temporal/
│   │   ├── best_delay_model/
│   │   └── top_airports.json
│   └── streaming/                    # Aşama 3 canlı modeli ve eşikleri
├── tools/                            # [Drive - Windows] Spark Parquet yazımı için Hadoop araçları
│   └── hadoop/
│       └── bin/
│           ├── winutils.exe
│           └── hadoop.dll
├── notebooks/
│   ├── 00_asama_3_teknik_savunma.ipynb
│   ├── 01_preprocessing_and_mapreduce.ipynb
│   ├── 02_mllib_delay_prediction.ipynb
│   ├── 03_structured_streaming_rotar_salgini.ipynb   # Aşama 3'ün kısa sunum defteri
│   ├── 03b_rotar_salgini_ayrintilar.ipynb            # Aşama 3'ün ayrıntıları
│   ├── 04_spark_sql.ipynb
│   └── 05_graphframes.ipynb
├── outputs/
│   ├── figures/                      # Rapor ve sunum için grafikler
│   └── metrics/                      # Deney ve model metrik özetleri
├── src/
│   ├── config.py                     # Merkezi yol, sütun ve dönem tanımları
│   ├── spark_utils.py                # Otomatik JDK 17 + Windows uyumlu SparkSession
│   ├── experiment.py                 # Dönemler, örnekleme, seçim ve metrikler
│   ├── validation.py                 # Adaylar, eşik eğrisi ve deney kontrolleri
│   ├── run_notebooks.py              # Sıralı çalıştırma ve çıktı kontrolleri
│   ├── verify_env.py                 # Spark + Java 17 + RDD + Parquet + MLlib ortam doğrulama testi
│   └── streaming/                    # Aşama 3: olaylar, üretici, motor, Spark sorguları, teşhis, pano
├── docker-compose.yml                # Aşama 3 için Kafka (isteğe bağlı)
├── sunum.bat                         # Sunumu tek tıkla açar (Windows)
├── DATA_CONTRACT.md                  # Ekip içi ortak Parquet şema sözleşmesi
├── requirements.txt
└── README.md
```
