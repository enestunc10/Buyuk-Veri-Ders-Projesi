# Aşama 3 · Rötar Salgını

Spark Structured Streaming ve Kafka ile canlı rötar epidemiyolojisi. 22 Aralık 2026.

## 1. Amaç

Aşama 2'nin modeli yalnız tarifeyi bilir. O an havalimanlarında ne olduğunu görmez. Bu aşama üç soruya canlı akış üzerinde yanıt verir:

1. Canlı ağ durumu eklenince, **kalkıştan 60 dakika önceki bilgiyle** yapılan rötar tahmini ne kadar iyileşir?
2. Ülke çapında bir kriz ne kadar erken fark edilir?
3. Kriz nereden çıktı? Akışın kendisi bozulursa kök neden ne? (bölüm 6)

Benzetme: rötar bulaşıcı bir hastalık, havalimanları şehirler, uçaklar taşıyıcı. Her havalimanının bir **ateşi**, ülkenin bir **R sayısı** var.

**Başarı ölçütü.** Sunumda akış canlı ve takılmadan çalışır. Kazanç, akışın kendisinden çıkan sayılarla gösterilir. Her formül tahtada anlatılabilir.

**Kapsam dışı.** Çok makineli küme, gerçek FAA beslemesi, dakika cinsinden gecikme tahmini, iptal tahmini.

**Kaçınılacaklar.** Sunumda internete veya Docker'a mahkûm kalmak. Ekibin Aşama 1–2 çıktılarını değiştirmek. Ölçülmemiş bir iddiayı yazmak.

## 2. Neden bu tasarım? Ön deneyler

Hepsi 2019–2021 ile eğitilip **2022'de** ölçüldü. 2023'e bakılmadı. Bunlar tasarım kararı veren ön deneylerdir. Son sistemin sayıları `outputs/metrics/stage3_training.json` ve `stage3_metrics.json` dosyalarındadır.

| Soru | Sonuç | Karar |
|---|---|---|
| Canlı bilgi işe yarıyor mu? | ROC-AUC 0,644 → 0,709 | Ana fikir doğrulandı |
| Basit 1 saatlik pencere yeter mi? | 0,658 | Yetmez |
| GBT mi, lojistik regresyon mu? | Aynı örneklemde 0,698'e karşı 0,708 | Sade olan daha iyi. Son seçim tam veriyle yapılacak |
| Kaç özellik gerekli? | 86 özellikle 0,712, 24 özellikle 0,709 | 24 |
| Bölge, uçak rotasyonu, bekleyen kuyruk | Her biri en çok +0,001 | Eklenmedi |
| Ağırlıkları akışta güncellemek | +0,0009 | Eklenmedi |
| Ne kadar önceden? | 0 dk 0,718 · 60 dk 0,711 · 120 dk 0,704 · 240 dk 0,695 | 60 dk |
| UTC dönüşümü doğru mu? | Tarifedeki yerel varışla %99,996 uyum | Güvenilir |

### Değerlendirilen yollar

| Yol | Artısı | Eksisi | Karar |
|---|---|---|---|
| **Rötar Salgını** | Ölçülebilir kazanç, güçlü görsellik, Aşama 2'ye bağlanır | En çok emek | Seçildi |
| Kriz Radarı (anomali) | Sade | Tahmini iyileştirmez | Krizi yakalama özelliği ana fikre katıldı |
| Canlı öğrenen model | Güçlü ölçüm | Görselliği zayıf, kazancı +0,0009 | Elendi |

### Motoru nerede çalıştıralım?

| Yol | Yığın süresi (bu bilgisayar) | Karar |
|---|---:|---|
| `applyInPandasWithState` | 12–16 sn | Elendi. Spark, Windows'ta her görev için yeni bir Python süreci açıyor |
| **Yerleşik pencere toplulaştırması + hafif son adım** | 0,6–1,8 sn | Seçildi |

Üstel unutmalı bir sayaç, dilim toplamlarının ağırlıklı toplamıdır. Bu yüzden ağır iş Spark'ın yerleşik ve dağıtık `groupBy(window, anahtar).sum` işlemine bırakılabilir.

## 3. Akış

```text
BTS 2023 ──► üretici ──► Kafka ──► Spark Structured Streaming ──► Kafka · Parquet · pano
             sanal saat   4 bölüm   4 sorgu
```

### Olaylar

| Olay | Zamanı (UTC) | Taşıdığı bilgi |
|---|---|---|
| `PLAN` | planlı kalkış − 60 dk | Tarife. Tahmini tetikler |
| `KALKTI` | gerçek kalkış | Kalkış gecikmesi |
| `ROTAR` | planlı kalkış + 15 dk, hâlâ kalkmadıysa | |
| `INDI` | gerçek iniş | Varış gecikmesi, yani gerçek etiket |
| `VARIS_ROTARI` | planlı varış + 15 dk, hâlâ inmediyse | Yönlendirilen uçuşta üretilmez, veri inişi vermiyor |
| `IPTAL` | planlı kalkış | Veri iptal anını vermiyor, en geç an varsayıldı |
| `SAAT` | her dakika | Uçuş yokken de akış saatini ilerletir |

`ROTAR` olayı krizin erken görülmesini sağlar. Uçağın kalkmasını beklemek, yer durdurmasında saatlerce kör kalmak olurdu.

Mesaj anahtarı uçuş kimliğidir. Aynı uçuşun olayları aynı Kafka bölümüne düşer ve sırası korunur.

### Üretici

Gerçek uçuşları olay sırasıyla, ayarlanabilir hızda yeniden oynatır (varsayılan ×240, 12 saat 3 dakikada). Spark geride kalırsa sanal saat bekler. Gerçek hayatı taklit etmek için sabit tohumla kusur ekler: kopya mesaj, 8 dakikaya kadar gecikme, bozuk JSON, su seviyesinden de geç mesaj ve **gelecek tarihli** mesaj.

### Spark sorguları

| Sorgu | Çıktı modu | Gösterdiği kavram |
|---|---|---|
| **Motor** | append | Su seviyesi, tekilleştirme, durağan tabloyla birleştirme, Aşama 2 modeli, pencere |
| **Canlı pencere** | update | 60 dk'lık, 15 dk kayan pencere. Ortalama gecikme ve > 60 dk alarmı |
| **Karne** | append | Tahmin ile sonucu buluşturan akış–akış birleştirmesi. Canlı ROC-AUC |
| **Karantina** | append | Bozuk ve gelecek tarihli mesajları gerekçesiyle ayırma |

Su seviyesi 10 dakikadır: bir dilim, sonundan 10 dakika sonra kesinleşir. Dilimi kapandıktan sonra gelen mesaj sayılır ama hesaba katılmaz.

Bu bekleme sonuç saatlerine yansır. Alarm, dilim sonundan 10 dakika sonraki saatiyle yazılır. Tahmin 60 dakika önceki bilgiyi kullanır, dilimi kapanınca kalkıştan 35–50 dakika önce yayımlanır.

Karantina filtresi su seviyesinden **önce** çalışır. Gelecek tarihli tek bir mesaj su seviyesini ileri sıçratıp gerçek verinin tamamını "geç kaldı" diye attırabilir. Ön deneyde bu yaşandı.

## 4. Salgın motoru

1. **Map.** Her olay, etkilediği varlıklara dağıtılır: kalkış havalimanı, varış havalimanı, şirket, ülke. Taşınan değerler gözlenen rötar *y* ve donmuş modelin beklediği rötar *p*.
2. **Reduce.** 15 dakikalık dilimlerde varlık başına toplanır. Toplama sırası sonucu değiştirmez.
3. **Son adım.** Dilim kapanınca unutkan sayaçlar güncellenir. Durum varlık başına sabit boyutludur.

**Ateş.** Yakın geçmişte gözlenen rötar, beklenenin kaç katı?

$$\theta=\frac{\kappa+\sum_i e^{-\Delta_i/\tau}\,y_i}{\kappa+\sum_i e^{-\Delta_i/\tau}\,p_i}\qquad \tau\in\{1\text{ sa},\,12\text{ sa}\}$$

θ = 1 normal, θ = 3 beklenenin üç katı. κ, az veride değeri 1'e çeker (Gama–Poisson modelinin sonsal ortalaması). Aynı model güven aralığını da verir.

**R sayısı.** Bugünkü rötar, bir önceki "kuşağın" tarifeye göre doğurması beklenenden fazla mı? Salgın hastalıklarda kullanılan Cori yönteminin uçuş hacmine göre düzeltilmiş hâli:

$$R_t=\frac{a+\sum_{s\in W} Y_s}{a+\sum_{s\in W}\Lambda_s},\qquad \Lambda_s=P_s\sum_{u}g_u\,r_{s-u}$$

$r$ geçmiş göreli risk, $g$ kuşak aralığı (ön deneyde ortalama 1,5 saat), $W$ son 2 saat. **R > 1 salgın büyüyor, R < 1 sönüyor.** Hava gibi ortak nedenleri de içerdiği için "görünür R" diye adlandırılır.

**Tahmin.** Donmuş modelin puanı ile 24 canlı özelliği birleştiren lojistik regresyon:

$$\operatorname{logit}P=\beta_0+\beta_1\operatorname{logit}p_{\text{donmuş}}+\sum_j\beta_j x_j$$

| Varlık | Sinyaller | Sayı |
|---|---|---:|
| Kalkış ve varış havalimanı | Oradan kalkanların, oraya inenlerin ve oraya gelmekte olanların ateşi × 2 hafıza | 12 |
| Şirket | Kalkış ve varış ateşi × 2 hafıza | 4 |
| Ülke | Kalkış ve varış ateşi × 2 hafıza | 4 |
| Dördü birden | Son 12 saatin iptal oranı | 4 |

Uçuş, yalnız `PLAN` olayından önce **kapanmış** dilimleri görür. Böylece geleceğe ait bilgi tahmine sızmaz.

**Sıcak başlangıç.** Sayaçlar boş başlarsa ilk saatlerde ateş yanlış ölçülür. Akış başlamadan önceki günler aynı fonksiyonlarla işlenir ve ilk durum dosyası olarak verilir.

### Eğitim

Ekibin dönem protokolü korunur. Her yılın donmuş puanı, **o yılı hiç görmemiş** bir modelden gelir.

| Puanlanan yıl | Puanı veren GBT | Kullanım |
|---|---|---|
| 2021 | 2019–2020 | Adayların eğitimi |
| 2022 | 2019–2021 | Aday seçimi, sonra son eğitim |
| 2023 | 2019–2022 (Aşama 2'nin kayıtlı modeli) | Yalnız canlı akışta test |

Adaylar LR, RF ve GBT. Seçim ölçütü 2022 ROC-AUC. Geçmiş özellikler, akışla **aynı fonksiyonlardan** üretilir.

## 5. Hatasızlık

- Kafka'da onaylı ve tekrarsız yazım, Spark'ta kontrol noktası, yığın numarasına göre üzerine yazan çıktı.
- Sonuç yalnız olay zamanına bağlıdır. Hız, yığın sınırları ve çökme sonucu **değiştirmemelidir**. Bu, testle kanıtlanır.
- Çökme testi en kötü anda yapılır: çıktı yazıldı, kontrol noktası henüz yazılmadı. Ön deneyde 21.027 mesajdan tam 20.000 tekil sonuç çıktı.

## 6. Teşhis: sıfırıncı hasta

İki hasta, tek soru: **fazlalık nerede toplanıyor?**

### Ağ: odak taraması

Kulldorff'un tarama istatistiği (1997). Her dilimde her havalimanının çevresine en yakın komşularla büyüyen daireler çizilir, her şirket ayrıca denenir. Bir aday için puan, "içerideki aksama oranı dışarıdakinden yüksek" açıklamasının olabilirlik kazancıdır:

$$c\,\ln\frac{c}{e}+(C-c)\,\ln\frac{C-c}{C-e}$$

En yüksek puanlı aday odaktır. Odak çıkarılınca ülke hâlâ beklenenin 2,25 katından (alarm eşiği) fazla aksıyorsa sorun ülke çapındadır.

| Karar | Gerekçe |
|---|---|
| Vaka = rötar + iptal | Personel krizlerinde uçuşlar çoğunlukla iptal edilir |
| Oraya gidecek uçuşlar da sayılır | Fırtınada gelen uçaklar kalkış yerinde bekletilir |
| Beklenen, varlığın 2022'deki olağan düzeyiyle çarpılır | Bazı şirketler her gün çok rötar yapar. Başka dönemler denendi, sonuç değişmedi |
| Son 1, 2 ve 3 saat birlikte taranır | Kısa pencere hızlı, uzun pencere güçlü |
| Puandan 2·ln(havalimanı sayısı) düşülür | Yöntemin bilinen eğilimi, odağı gereğinden geniş çizmektir. 2022'nin kurgusal krizlerinde şirketleri ayırmayı kolaylaştırdı |
| 6,5 puan şüphe, 10 puan kesin | Rötarlar şansa dağılsaydı yaklaşık 100 ve 1000 taramada bir aşılırdı |

Bir tarama yaklaşık 3 ms sürer. Motorun belleğini okur, değiştirmez. Tahminler bundan etkilenmez.

### Akış: doktor

Yarım saniyede bir Kafka'daki bölüm sonlarına, okunan mesajlara, karantinaya ve son dilimin hesap ve yazma süresine bakar. Üç adımı (belirti, aday nedenler, karar) AutoDiagn'dan (Demirbaga ve ark., 2022) esinlenir. Sekiz aday, kaynaktan çıktıya doğru sıralıdır ve olağan dışına çıkan ilk halka suçlanır:

`Kafka yanıt vermiyor → üretici sustu → bozuk veri → dengesiz bölüm → mesaj seli → Spark ilerlemiyor → hesap yavaş → yavaş depolama`

| Karar | Gerekçe |
|---|---|
| Spark'ın dışında çalışır, Kafka'ya doğrudan bakar | Hasta donduğunda da konuşabilmeli |
| Olağan değerler yalnız sağlıklı anlarda öğrenilir | Hastalık, hastanın olağanı sayılmamalı |
| Tek yavaş dilim hastalık değildir | Çöp toplama ve virüs taraması tek dilimi uzatabiliyor |
| Selden sonraki 15 saniyedeki yavaşlık yeni teşhis değildir | Artçısıdır |
| Kurallar, öğrenen model değil | Karar gösterilebilir: hangi aday elendi, hangi sınır aşıldı. Etiketli arıza verisi yok |

### Deney masası

Panodan çalışan akışa beş arızadan biri verilebilir veya haritada seçilen noktada 400 km yarıçaplı bölgede üç saatlik kurgusal fırtına çıkarılabilir. Doktor ve tarama bundan haber almaz. Arızalar tahminleri değiştirmez, fırtına değiştirir ve pano bunu yazar.

## 7. Ölçümler

1. **2023 testi.** Ocak–Ağustos'un tamamı Kafka ve Spark'tan geçirilir. ROC-AUC, PR-AUC, log-kayıp, kalibrasyon, aynı alarm sayısında yakalanan rötar.
2. **Değişmezlik.** Farklı hız, kusurlu akış ve çökme sonrasında tahmin tablosu aynı mı?
3. **Krizler.** Sistem 2023'ün en ağır günlerini kendi sıralar, sonra belgelenmiş olaylarla karşılaştırılır. 11 Ocak FAA arızasında R alarmının anı, klasik eşik alarmıyla ve resmî duyurularla kıyaslanır. İki alarm da aynı bütçeyle ayarlanır: 2022'de yılda en çok 24 kez çalan en düşük eşik.
4. **Performans.** Yığın süresi ve bir dilimin kapanabildiği andan sonucun yazılmasına kadar geçen süre.
5. **Teşhis.** Haberlere geçmiş 14 olay (liste ve yanıtlar algoritmadan önce yazıldı), 2023'e rastgele yerleştirilen 750 kurgusal kriz, canlı akışa rastgele sırayla verilen arızalar.

## 8. Sunum

`notebooks/03_structured_streaming_rotar_salgini.ipynb` kısa sunum defteridir ve baştan sona canlı çalışır. Formüller, sınavlar ve çökme deneyi `notebooks/03b_rotar_salgini_ayrintilar.ipynb` ek defterindedir. Senaryo 11 Ocak 2023, ikinci örnek gün 18 Nisan 2023 (Southwest arızası). Defterin içinde açılan pano internetsiz çalışır. Sade görünümle açılır: ABD haritası, rötarın normale oranı, alarm ve sistemin durumu. **Ayrıntılar** düğmesi R sayısını, kalkıştan önce yakalanan rötarların yarışını, alarm günlüğünü ve akış sağlığını gösterir. Ayrıca soru–cevap biçiminde bir teknik savunma defteri hazırlanır.

**Deney.** Üçüncü senaryo, 23 Mayıs 2023, sakin bir gündür. Sınıf haritada bir yer ve bir arıza seçer, sistem ikisini de kendi bulur.

**Taşınabilirlik.** Canlı gösterimin gereksindiği uçuşlar ve modeller depoyla gelir (`data/sunum`, 1,2 MB), Drive gerekmez. Kafka üç yoldan bulunur: açık olan, Docker, Docker'sız. Çalışma dosyaları OneDrive dışında `%USERPROFILE%\ymh421` altında durur. Java'nın dili İngilizceye sabitlenir, çünkü Türkçe Windows'ta Kafka "İ" harfi yüzünden açılmıyor. `Masaüstü` gibi Türkçe harfli klasörlerde Spark'ın betiği ile Java farklı kod sayfası kullanıyor, bu da düzeltilir. Kafka konuları silinmez, her koşu yeni konu adı kullanır, çünkü Windows'ta konu silmek Kafka'yı çökertiyor.

## 9. Dosyalar

| Yer | İçerik |
|---|---|
| `src/streaming/` | Olaylar, üretici, Kafka başlatıcı, motor, Spark sorguları, eğitim, teşhis (`focus`, `doctor`, `lab`), pano |
| `data/sunum/` | Canlı gösterimin küçük veri ve model paketi |
| `notebooks/` | Kısa sunum defteri, ayrıntı defteri ve savunma defteri |
| `tests/` | Olay, motor, akış ve çökme testleri |
| `docker-compose.yml` | Kafka |
| `outputs/metrics/stage3_*.json`, `outputs/figures/stage3_*` | Sonuçlar |

Ortak dosyalarda yalnız ekleme yapılır: `README.md`, `DATA_CONTRACT.md`, `requirements.txt`. Tahmin ve nabız tabloları Aşama 4 ve 5'in kullanabileceği Parquet olarak yazılır.

## 10. Sınırlar

- Veri tüm uçuşların yaklaşık onda biri. Küçük havalimanlarında ateş az gözleme dayanır, güven aralığı bu yüzden gösterilir.
- 11 Ocak senaryosu bilindiği için seçildi. Sistemin kriz sıralaması ise bu bilgiyi kullanmaz.
- Teşhis bir ilişkidir, kanıtlanmış neden değildir. Doktor, listesinde olmayan bir nedeni söyleyemez.
- 2023, Aşama 2'nin ilk deneyinde görülmüştü. Bu yüzden bağımsız dış doğrulama sayılmaz.
