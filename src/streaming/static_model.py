"""Donmuş model: Aşama 2'nin kayıtlı GBT'si ve aynı ayarlarla eğitilen önceki dönem modelleri."""

import json
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.util import JavaMLReader
from pyspark.sql import functions as F

from src.config import BEST_MODEL_DIR, PRE_FLIGHT_NUMERIC_COLS, RANDOM_SEED
from src.experiment import balanced_weights
from src.streaming.settings import DELAY_RULE, packed

CATEGORICAL = ["AIRLINE_CODE", "ORIGIN_GRP", "DEST_GRP", "DEP_TIME_BLOCK", "SEASON"]
GBT_SETTINGS = dict(maxDepth=6, maxIter=30)  # Aşama 2'de 2022 doğrulamasıyla seçilen ayar
TOP_K = 50


def load_pipeline(folder):
    """PipelineModel.load ile aynı modeli JVM'de okur. Windows'ta Python işçi süreci açmadığı için hızlıdır."""
    return JavaMLReader(PipelineModel).load(str(folder))


class FrozenModel:
    """Uçuş öncesi tarifeden rötar olasılığı. Akışta yeniden eğitilmez."""

    def __init__(self, model, reference):
        if reference["pipeline_uid"] != model.uid:
            raise ValueError("Model ve havalimanı listesi aynı eğitime ait değil.")
        if reference.get("best_regime", "A") != "A":
            raise ValueError("Bu akış yalnız A stratejisiyle eğitilen modeli destekler.")
        self.model, self.reference = model, reference
        self.weights = {int(k): float(v) for k, v in reference["weights"].items()}

    @property
    def alert_threshold(self):
        """Aşama 2'nin 0,50 kararına karşılık gelen olasılık."""
        return self.weights[0] / (self.weights[0] + self.weights[1])

    @classmethod
    def load(cls, folder):
        folder = Path(folder)
        reference = json.loads((folder / "top_airports.json").read_text(encoding="utf-8"))
        return cls(load_pipeline(folder / "best_delay_model"), reference)

    @classmethod
    def stage2(cls):
        folder = packed(BEST_MODEL_DIR.parent)
        reference = json.loads((folder / "top_airports.json").read_text(encoding="utf-8"))
        if reference.get("delay_rule") != DELAY_RULE:
            import warnings
            warnings.warn("Eski sunum modeli ≥15 dk ile eğitildi. >15 dk için tam_analiz.bat çalıştırın.",
                          RuntimeWarning, stacklevel=2)
        return cls.load(folder)

    def save(self, folder):
        folder = Path(folder)
        self.model.write().overwrite().save(str(folder / "best_delay_model"))
        (folder / "top_airports.json").write_text(json.dumps(self.reference, indent=2), encoding="utf-8")

    def group_airports(self, frame):
        for column, key in (("ORIGIN", "top_origins"), ("DEST", "top_dests")):
            known = F.col(column).isin(self.reference[key])
            frame = frame.withColumn(column + "_GRP", F.when(known, F.col(column)).otherwise("OTHER"))
        return frame

    def score(self, frame):
        """P_FROZEN olasılığını ve logitini ekle.

        Eğitimdeki sınıf ağırlıkları skoru yükseltir. Ağırlıkların oranı geri alınınca skor yeniden
        olasılık gibi okunur ve bir grubun beklenen rötar sayısı, olasılıkların toplamı olur.
        """
        score = vector_to_array("probability")[1]
        on_time, late = self.weights[0], self.weights[1]
        probability = score * on_time / (score * on_time + (1 - score) * late)
        return (
            self.model.transform(self.group_airports(frame))
            .select(*frame.columns, probability.alias("P_FROZEN"))
            .withColumn("LP_FROZEN", F.log(F.col("P_FROZEN") / (1 - F.col("P_FROZEN"))))
        )


def train_frozen(flights):
    """Aşama 2'deki seçilmiş yapılandırmayı verilen dönemle eğit (flights_ml şeması)."""
    data = flights.withColumn("label", F.col("IS_DELAYED").cast("double"))
    counts = {int(r.label): r["count"] for r in data.groupBy("label").count().collect()}
    weights = balanced_weights(counts)

    def top(column):
        rows = data.groupBy(column).count().orderBy(F.desc("count"), F.asc(column)).limit(TOP_K).collect()
        return [row[column] for row in rows]

    reference = dict(top_origins=top("ORIGIN"), top_dests=top("DEST"), weights=weights, class_counts=counts,
                     train_rows=sum(counts.values()), best_regime="A", algorithm="GBT", params=GBT_SETTINGS)
    imputed = [f"{c}_IMP" for c in PRE_FLIGHT_NUMERIC_COLS]
    indexed, encoded = [f"{c}_IDX" for c in CATEGORICAL], [f"{c}_OHE" for c in CATEGORICAL]
    stages = [Imputer(inputCols=PRE_FLIGHT_NUMERIC_COLS, outputCols=imputed, strategy="median")]
    stages += [StringIndexer(inputCol=c, outputCol=i, handleInvalid="keep") for c, i in zip(CATEGORICAL, indexed)]
    stages += [
        OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep"),
        VectorAssembler(inputCols=encoded + imputed, outputCol="features", handleInvalid="keep"),
        GBTClassifier(weightCol="classWeight", seed=RANDOM_SEED, **GBT_SETTINGS),
    ]
    frozen = FrozenModel.__new__(FrozenModel)
    frozen.reference, frozen.weights = reference, weights
    weighted = data.withColumn("classWeight", F.when(F.col("label") == 1, weights[1]).otherwise(weights[0]))
    frozen.model = Pipeline(stages=stages).fit(frozen.group_airports(weighted))
    reference["pipeline_uid"] = frozen.model.uid
    return frozen
