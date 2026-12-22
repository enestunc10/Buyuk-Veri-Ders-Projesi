# Ekip İçi Veri Sözleşmesi (Data Contract)

Bu belge, **Aşama 1 (Veri Ön İşleme & MapReduce)** sonunda üretilen temizlenmiş Parquet tablolarının şemasını tanımlar. **Aşama 2 (MLlib)**, **Aşama 3 (Structured Streaming)**, **Aşama 4 (Spark SQL)** ve **Aşama 5 (GraphFrames)** doğrudan bu dosyalardan okuyarak tüm ekip boyunca tutarlı sonuçlar üretir.

---

## Üretilen Ortak Tablolar (`data/processed/`)

### 1. `flights_clean.parquet` (Ana Uçuş Tablosu — 41 Sütun — Aşama 3, 4 ve 5 için)
İptal ve yönlendirme bayrakları korunmuş, tarih/saat/dönem sütunları türetilmiş, tekrarlanan ve geçersiz havalimanı kodlu kayıtları temizlenmiş tüm uçuşlar (1 Ocak 2019 – 31 Ağustos 2023, 3.000.000 kayıt).

| Sütun | Tip | Açıklama |
| :--- | :--- | :--- |
| `FL_DATE` | `date` | Uçuş tarihi (`YYYY-MM-DD`) |
| `YEAR` | `int` | Uçuş yılı (`2019`–`2023`) |
| `MONTH` | `int` | Ay (`1`–`12`) |
| `DAY_OF_WEEK` | `int` | Haftanın günü (`1`=Pazar ... `7`=Cumartesi, Spark `dayofweek`) |
| `IS_WEEKEND` | `int` | Hafta sonu bayrağı (`1` = Cts/Paz, `0` = Hafta içi) |
| `SEASON` | `string` | Mevsim (`Winter`, `Spring`, `Summer`, `Fall`) |
| `COVID_PERIOD` | `string` | Dönem etiketi (`PRE_COVID`, `COVID`, `POST_COVID`) |
| `AIRLINE` | `string` | Havayolu tam adı |
| `AIRLINE_CODE` | `string` | 2 karakterli IATA havayolu kodu (örn. `AA`, `DL`, `UA`) |
| `DOT_CODE` | `int` | US DOT taşıyıcı kodu |
| `FL_NUMBER` | `int` | Uçuş numarası |
| `ORIGIN` | `string` | Kalkış havalimanı 3 harfli IATA kodu (örn. `ATL`, `JFK`) |
| `ORIGIN_CITY` | `string` | Kalkış şehri ve eyaleti |
| `DEST` | `string` | Varış havalimanı 3 harfli IATA kodu |
| `DEST_CITY` | `string` | Varış şehri ve eyaleti |
| `CRS_DEP_TIME` | `int` | Planlanan kalkış (`HHMM`) |
| `CRS_DEP_HOUR` | `int` | Planlanan kalkış saati (`0`–`23`) |
| `DEP_TIME_BLOCK` | `string` | Saat dilimi (`Night`, `Morning`, `Afternoon`, `Evening`) |
| `DEP_TIME` | `double` | Gerçekleşen kalkış saati (`HHMM`; iptallerde `NULL`) |
| `DEP_DELAY` | `double` | Gerçek kalkış gecikmesi (dk; iptal uçuşlarda `NULL`) |
| `TAXI_OUT` | `double` | Kalkış öncesi taksi süresi (dk; iptallerde `NULL`) |
| `WHEELS_OFF` | `double` | Teker kesme saati (`HHMM`; iptallerde `NULL`) |
| `WHEELS_ON` | `double` | Teker koyma saati (`HHMM`; iptal/yönlendirmelerde `NULL`) |
| `TAXI_IN` | `double` | İniş sonrası taksi süresi (dk; iptal/yönlendirmelerde `NULL`) |
| `CRS_ARR_TIME` | `int` | Planlanan varış saati (`HHMM`) |
| `ARR_TIME` | `double` | Gerçekleşen varış saati (`HHMM`; iptal/yönlendirmelerde `NULL`) |
| `ARR_DELAY` | `double` | Gerçek varış gecikmesi (dk; iptal/yönlendirilen uçuşlarda `NULL`) |
| `IS_DELAYED` | `int` | Proje rötar bayrağı (`1` if `ARR_DELAY > 15`, `0` aksi halde; iptallerde `NULL`) |
| `IS_CRITICAL_DELAY` | `int` | Kritik rötar bayrağı (`1` if `ARR_DELAY > 60`, `0` aksi halde; iptallerde `NULL`) |
| `CANCELLED` | `int` | İptal bayrağı (`0` veya `1`) |
| `CANCELLATION_CODE` | `string` | İptal kodu (`A`=Carrier, `B`=Weather, `C`=NAS, `D`=Security, `NONE`) |
| `DIVERTED` | `int` | Yönlendirme bayrağı (`0` veya `1`) |
| `CRS_ELAPSED_TIME` | `double` | Planlanan uçuş süresi (dk) |
| `ELAPSED_TIME` | `double` | Gerçekleşen uçuş süresi (dk) |
| `AIR_TIME` | `double` | Havada geçen süre (dk) |
| `DISTANCE` | `double` | Uçuş mesafesi (mil) |
| `DELAY_DUE_CARRIER` | `double` | Havayolu kaynaklı gecikme (dk, `0.0` ile doldurulmuş) |
| `DELAY_DUE_WEATHER` | `double` | Hava durumu kaynaklı gecikme (dk, `0.0` ile doldurulmuş) |
| `DELAY_DUE_NAS` | `double` | Ulusal hava sahası sistemi kaynaklı gecikme (dk, `0.0` ile doldurulmuş) |
| `DELAY_DUE_SECURITY` | `double` | Güvenlik kaynaklı gecikme (dk, `0.0` ile doldurulmuş) |
| `DELAY_DUE_LATE_AIRCRAFT` | `double` | Önceki uçağın geç gelmesi kaynaklı gecikme (dk, `0.0` ile doldurulmuş) |

---

### 2. `flights_ml.parquet` (Makine Öğrenmesi Tablosu — 45 Sütun — Aşama 2 ve Opsiyonel Aşama 3 Replay için)
`flights_clean.parquet` tablosunun yalnızca gerçekleşen (`CANCELLED == 0`, `DIVERTED == 0`, `ARR_DELAY` dolu ve `CRS_ELAPSED_TIME > 0`) **2.913.802** satırından oluşur; ayrıca OpenFlights koordinatları (`ORIGIN_LAT`, `ORIGIN_LON`, `DEST_LAT`, `DEST_LON`) ile zenginleştirilmiş ve `IS_DELAYED` hedef etiketi kesinleştirilmiştir.

---

### 3. `airports.parquet` (Havalimanı Referans Tablosu — Aşama 4 `JOIN` ve Aşama 5 `vertices` için)
OpenFlights `airports.dat` kaynağından temizlenmiş ve 3 harfli geçerli `IATA_CODE` değerine sahip havalimanları.

| Sütun | Tip | Açıklama |
| :--- | :--- | :--- |
| `IATA_CODE` | `string` | 3 harfli IATA kodu (GraphFrames için `id` sütunu olarak doğrudan kullanılabilir) |
| `AIRPORT_NAME` | `string` | Havalimanı tam adı |
| `CITY` | `string` | Şehir |
| `COUNTRY` | `string` | Ülke |
| `LATITUDE` | `double` | Enlem |
| `LONGITUDE` | `double` | Boylam |
| `ALTITUDE_FT` | `int` | Rakım (feet) |
| `TZ_DATABASE` | `string` | Saat dilimi (örn. `America/New_York`) |

---

### 4. `airlines.parquet` (Havayolu Referans Tablosu — Aşama 4 `JOIN` için)

| Sütun | Tip | Açıklama |
| :--- | :--- | :--- |
| `AIRLINE_CODE` | `string` | 2 karakterli IATA havayolu kodu |
| `AIRLINE` | `string` | Havayolu tam adı |
| `DOT_CODE` | `int` | US DOT taşıyıcı kodu |
| `OF_ID` | `string` | OpenFlights kayıt numarası |
| `OF_NAME` | `string` | IATA ile eşleşen tarihsel OpenFlights adı |
| `OF_ICAO` | `string` | OpenFlights ICAO kodu |

Havayolu anahtarı `AIRLINE_CODE` ve `DOT_CODE` çiftidir. OpenFlights referansındaki ad tarihsel olabilir. Uçuş tarihindeki taşıyıcı için BTS adı kullanılır.

---

## Aşama 3'ün ürettiği tablolar

Sekiz aylık akış koşusunun çıktılarıdır. Aşama 4 (`JOIN`) ve Aşama 5 (kenar ağırlığı) doğrudan kullanabilir.

### 5. `stream_predictions.parquet` (kalkıştan 60 dakika önceki bilgiyle tahminler)

| Sütun | Tip | Açıklama |
| :--- | :--- | :--- |
| `FLIGHT_ID` | `string` | `FL_DATE\|AIRLINE_CODE\|FL_NUMBER\|ORIGIN\|DEST\|CRS_DEP_TIME` (saat dört haneli) |
| `FL_DATE`, `AIRLINE_CODE`, `ORIGIN`, `DEST` | `string` | Uçuş bilgileri |
| `PLAN_TIME` | `long` | Bilginin kesildiği an: planlı kalkış − 60 dk, UTC milisaniye |
| `P_FROZEN` | `double` | Aşama 2 modelinin rötar olasılığı (sınıf ağırlığı geri alınmış) |
| `P_LIVE` | `double` | Canlı modelin rötar olasılığı |
| `K_*`, `V_*`, `S_*`, `U_*` | `double` | Tahmin anındaki 24 canlı özellik: kalkış havalimanı, varış havalimanı, şirket, ülke |

### 6. `stream_pulse.parquet` (salgın nabzı)

Ülke ve şirketler 15 dakikada bir, havalimanları saat başında.

| Sütun | Tip | Açıklama |
| :--- | :--- | :--- |
| `SLOT` | `long` | Dilimin başlangıcı, UTC saniye |
| `KEY` | `string` | `H:ATL` havalimanı, `S:DL` şirket, `U` ülke |
| `fever`, `fever_lo`, `fever_hi` | `double` | Ateş ve %90 aralığı. 1 = normal |
| `r`, `r_lo`, `r_hi` | `double` | R sayısı ve %90 aralığı |
| `late`, `expected`, `departures`, `mean_delay` | `double` | Son 1 saat: rötarlı kalkış, beklenen rötar, kalkış sayısı, ortalama gecikme (dk) |
| `cancel_rate` | `double` | Son 12 saatin iptal oranı |
| `alarm_since` | `long` | Alarmın başladığı dilim, alarm yoksa 0 |

```python
# Aşama 4 örneği: en ateşli saatler ile havalimanı adları
spark.read.parquet("data/processed/stream_pulse.parquet").createOrReplaceTempView("nabiz")
spark.sql("""
    SELECT a.AIRPORT_NAME, timestamp_seconds(n.SLOT) AS saat, round(n.fever, 1) AS ates, n.late
    FROM nabiz n JOIN airports a ON n.KEY = concat('H:', a.IATA_CODE)
    WHERE n.expected >= 1 ORDER BY n.fever_lo DESC LIMIT 20
""").show()
```

### Kafka konuları

Her koşu kendi adını kullanır: `ucus-olaylari-<koşu>`, `tahminler-<koşu>`, `karantina-<koşu>`. Anahtar uçuş kimliğidir.

| Olay (`EVENT`) | `EVENT_TIME` (UTC ms) | `DELAY` |
| :--- | :--- | :--- |
| `PLAN` | planlı kalkış − 60 dk | boş |
| `KALKTI` | gerçek kalkış | kalkış gecikmesi (dk) |
| `ROTAR` | planlı kalkış + 16 dk, uçak hâlâ yerdeyse | boş |
| `INDI` | gerçek iniş | varış gecikmesi (dk) |
| `VARIS_ROTARI` | planlı varış + 16 dk, uçak hâlâ inmediyse | boş |
| `IPTAL` | planlı kalkış (varsayım) | boş |
| `SAAT` | her dakika, her bölüme | boş |

---

## Modelle veri alışverişi

Tam çalıştırmada ikinci defter `models/temporal/` altına modeli ve aynı eğitime ait `top_airports.json` dosyasını yazar. `temporal_v3` ana modeli A stratejisiyle çalışır. B yalnız doğrulama kontrolüdür. Modelin `probability[1]` alanı pozitif sınıfın sıralama skorudur. Sınıf ağırlıklı eğitim nedeniyle doğrudan kalibre edilmiş olasılık gibi kullanılmamalıdır. Uyarı kararı `prediction` sütunundadır. `validation_f1_optimum` akışta uygulanmaz. Eğitimdeki grupları korumak için dizileri akış verisinden tekrar hesaplamayın. Önceki model ve demo dosyaları bu çiftle karıştırılmamalıdır.

## Diğer Aşamalar İçin Hızlı Kullanım Örnekleri

```python
# Aşama 3 (Structured Streaming + Aşama 2 Model Entegrasyonu):
# ÖNEMLİ: models/temporal/best_delay_model; ORIGIN_GRP ve DEST_GRP'nin yanı sıra OpenFlights
# koordinat sütunlarını da (ORIGIN_LAT, ORIGIN_LON, DEST_LAT, DEST_LON) bekler.
# - Producer doğrudan `flights_ml.parquet` üzerinden replay yapıyorsa koordinatlar hazırdır.
# - Producer `flights_clean.parquet` üzerinden replay yapıyorsa aşağıdaki gibi `airports.parquet`
#   ile static-stream broadcast join uygulanmalıdır.
import json
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

with open("models/temporal/top_airports.json", encoding="utf-8") as f:
    top_airports = json.load(f)
model = PipelineModel.load("models/temporal/best_delay_model")
assert model.uid == top_airports["pipeline_uid"]

# Eğer akış verisinde (ör. flights_clean.parquet replay) koordinat sütunları yoksa ekle:
airports_ref = spark.read.parquet("data/processed/airports.parquet")
origin_coords = airports_ref.select(
    F.col("IATA_CODE").alias("ORIGIN"),
    F.col("LATITUDE").alias("ORIGIN_LAT"),
    F.col("LONGITUDE").alias("ORIGIN_LON"),
)
dest_coords = airports_ref.select(
    F.col("IATA_CODE").alias("DEST"),
    F.col("LATITUDE").alias("DEST_LAT"),
    F.col("LONGITUDE").alias("DEST_LON"),
)
# stream_df = (
#     stream_df
#     .join(F.broadcast(origin_coords), on="ORIGIN", how="left")
#     .join(F.broadcast(dest_coords), on="DEST", how="left")
#     .withColumn("IS_COVID", (F.col("COVID_PERIOD") == "COVID").cast("int"))
#     .withColumn("ORIGIN_GRP", F.when(F.col("ORIGIN").isin(top_airports["top_origins"]), F.col("ORIGIN")).otherwise("OTHER"))
#     .withColumn("DEST_GRP", F.when(F.col("DEST").isin(top_airports["top_dests"]), F.col("DEST")).otherwise("OTHER"))
# )
# scored_stream_df = model.transform(stream_df)

# Aşama 4 (Spark SQL):
spark.read.parquet("data/processed/flights_clean.parquet").createOrReplaceTempView("flights")
spark.read.parquet("data/processed/airports.parquet").createOrReplaceTempView("airports")
spark.read.parquet("data/processed/airlines.parquet").createOrReplaceTempView("airlines")

# Aşama 5 (GraphFrames):
vertices = spark.read.parquet("data/processed/airports.parquet").withColumnRenamed("IATA_CODE", "id")
edges = (
    spark.read.parquet("data/processed/flights_clean.parquet")
    .filter("CANCELLED = 0")
    .groupBy("ORIGIN", "DEST")
    .agg(...)  # src=ORIGIN, dst=DEST, flight_count, avg_delay
)
```
