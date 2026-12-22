"""Zamansal deney v3 için model seçimi ve duyarlılık kontrolleri."""
from math import isfinite

from src.experiment import (
    classification_metrics, confusion_sums, select_validation, spark_classification_metrics,
)


def search_grid(demo=False):
    """Her algoritma için ilk sırada temel ayar ve toplamda eşit sayıda aday."""
    if demo:
        return {
            "LR": [dict(maxIter=8, regParam=x) for x in (0.01, 0.1)],
            "DT": [dict(maxDepth=d) for d in (4, 6)],
            "RF": [dict(numTrees=6, maxDepth=d) for d in (4, 6)],
            "GBT": [dict(maxDepth=d, maxIter=n) for d, n in ((3, 4), (4, 6))],
        }
    return {
        "LR": [dict(maxIter=25, regParam=x) for x in (0.01, 0.001, 0.1)],
        "DT": [dict(maxDepth=d) for d in (8, 5, 11)],
        "RF": [dict(numTrees=n, maxDepth=d) for n, d in ((25, 7), (25, 5), (40, 9))],
        "GBT": [dict(maxDepth=d, maxIter=n) for d, n in ((5, 20), (4, 30), (6, 30))],
    }


def spark_threshold_analysis(scores):
    """17 eşiği Spark'ta karşılaştır ve F1 lideri ile sıralı eğriyi birlikte döndür."""
    from pyspark.sql import functions as F

    # Eşit skor sınıf 0'dır. Her uçuş için aşılan eşik sayısını hesapla.
    bucket = sum((F.col("score") > F.lit(i / 20)).cast("int") for i in range(2, 19))
    histogram = scores.groupBy("label", bucket.alias("bucket")).count()

    # 17 eşiği en fazla 2 x 18 frekans satırıyla eşleştir.
    thresholds = scores.sparkSession.range(2, 19, numPartitions=1).select(
        (F.col("id") - 1).alias("index"), (F.col("id") / 20).alias("threshold")
    )
    counts = (
        histogram.crossJoin(F.broadcast(thresholds))
        .groupBy("threshold")
        .agg(*confusion_sums(F.col("bucket") >= F.col("index"), F.col("count")))
    )
    curve = spark_classification_metrics(counts)
    point = F.struct(*curve.columns)
    # Önce yüksek F1, eşitlikte 0,50'ye yakınlık, sonra küçük eşik.
    priority = F.struct(-F.col("F1_Delay"), F.abs(F.col("threshold") - 0.5), F.col("threshold"))
    result = curve.agg(
        F.sort_array(F.collect_list(point)).alias("points"),
        F.min_by(point, priority).alias("optimal"),
    ).first()
    return [row.asDict() for row in result.points], result.optimal.asDict()


# Kayıtlı raporlar ve testler için Spark'tan bağımsız referans hesapları.
def threshold_curve(histogram):
    """j grubundaki her skor, taranan eşiklerin tam olarak j tanesini aşar."""
    rows = []
    for index in range(1, 18):
        tn, fp, fn, tp = [
            sum(count for (y, bucket), count in histogram.items()
                if y == label and (bucket >= index) == alert)
            for label in (0, 1) for alert in (False, True)
        ]
        rows.append(dict(threshold=(index+1)/20, **classification_metrics(tn, fp, fn, tp)))
    return rows


def best_threshold(rows):
    """F1 eşitliğinde varsayılan karara en yakın eşiği tercih et."""
    return max(rows, key=lambda r: (r["F1_Delay"], -abs(r["threshold"] - 0.5)))


def choose_families(rows, demo):
    grid = search_grid(demo)
    expected = [(alg, p) for alg in grid for p in grid[alg]]
    if [(r["algorithm"], r["params"]) for r in rows] != expected:
        raise ValueError("Arama tablosunda eksik veya sırası değişmiş aday var.")
    if any(r["regime"] != "A" or not r["coordinates"] or r["top_k"] != 50
           or not r["weighted"] or r["seed"] != 42 for r in rows):
        raise ValueError("Kontrol deneyi seçime giremez.")
    return [select_validation([r for r in rows if r["algorithm"] == alg]) for alg in grid]


def check_diagnostics(report):
    """Kontrol ayarlarını, eşikleri ve değerlendirme dönemlerini karşılaştır."""
    winner = report["selected_validation"]
    reference = report["diagnostic"]
    curve = reference["thresholds"]
    controls = report["controls"]
    seeds = report["rf_seeds"]
    drift = report["covid_drift_experiment"]
    fields = ("TN", "FP", "FN", "TP")

    def classes(row):
        return row["TN"] + row["FP"], row["FN"] + row["TP"]

    if (report["score"] != "probability[1]" or report["decision_threshold"] != 0.5
            or [r["threshold"] for r in curve] != [i / 20 for i in range(2, 19)]
            or report["validation_f1_optimum"] != best_threshold(curve)
            or any(curve[8][k] != reference[k] for k in fields)):
        raise ValueError("Eşik taraması veya varsayılan karar tutarsız.")
    if ([(r["top_k"], r["weighted"]) for r in controls] != [(20, True), (100, True), (50, False)]
            or [r["seed"] for r in seeds] != [42, 73, 101]
            or [r["regime"] for r in drift] != ["A", "B", "C"]
            or any(r["algorithm"] != "RF" or r["params"] != seeds[0]["params"] for r in seeds)
            or any(r["algorithm"] != winner["algorithm"] or r["params"] != winner["params"]
                   for r in [reference] + controls)):
        raise ValueError("Duyarlılık deneylerinin ayarları hatalı.")
    if sum(classes(reference["training"])) != winner["train_rows"]:
        raise ValueError("Eğitim metrikleri ve eğitim sayısı uyuşmuyor.")
    repeats = report["winner_seeds"]
    if winner["algorithm"] == "LR":
        if repeats:
            raise ValueError("LR için tohum tanımlı değil.")
    elif ([r["seed"] for r in repeats] != [42, 73, 101] or repeats[0] != winner
          or any(r["params"] != winner["params"] or r["algorithm"] != winner["algorithm"]
                 for r in repeats)):
        raise ValueError("Seçilen modelin tohum deneyi eksik.")
    rows = repeats + report["search_results"] + [reference, report["without_coordinates"]] + controls + seeds + drift
    if any(not all(isfinite(r[k]) and 0 <= r[k] <= 1 for k in ("AUC_ROC","AUC_PR"))
           or r.get("period") != "validation" for r in rows):
        raise ValueError("AUC veya doğrulama dönemi hatalı.")
    if (reference["top_k"] != 50 or not reference["weighted"]
            or any(r["regime"] != "A" or not r["coordinates"] or r["seed"] != 42
                   for r in controls + [reference])
            or any(r["params"] != drift[0]["params"] or r["algorithm"] != "GBT"
                   for r in drift + [report["without_coordinates"]])
            or seeds[0] != next(r for r in report["model_comparison"] if r["algorithm"] == "RF")):
        raise ValueError("Referans ayarları kontrol gruplarıyla uyuşmuyor.")
    if any(a["FP"] < b["FP"] or a["TP"] < b["TP"] for a,b in zip(curve, curve[1:])):
        raise ValueError("Eşik yükseldiğinde pozitif karar sayısı artamaz.")
    for row in rows + curve:
        if classes(row) != classes(winner) or row.get("period", "validation") != "validation":
            raise ValueError("Doğrulama uçuşlarının dağılımı farklı.")
        for key, score in classification_metrics(*(row[k] for k in fields)).items():
            if not isfinite(row[key]) or abs(row[key] - score) > 1e-9:
                raise ValueError("Doğrulama metrikleri hata matrisiyle uyuşmuyor.")
    if any("raw_auc_roc" not in r or "raw_auc_pr" not in r
           for r in report["search_results"] if r["algorithm"] == "DT"):
        raise ValueError("Karar ağacının ham skor denetimi eksik.")
