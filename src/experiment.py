"""Uçuş deneyinin dönemleri, çıktı yolları ve doğrulama kuralları."""

from dataclasses import dataclass
from datetime import date
from math import isfinite

from src.config import (
    BEST_MODEL_DIR, DEMO_FRACTION, FIRST_YEAR, OUTPUTS_DIR, PROCESSED_DIR,
    TEST_END_DATE, TEST_YEAR, VALIDATION_YEAR,
)


@dataclass(frozen=True)
class RunPaths:
    demo: bool = False

    @property
    def output(self):
        return OUTPUTS_DIR / "demo" if self.demo else OUTPUTS_DIR

    @property
    def processed(self):
        return self.output / "processed" if self.demo else PROCESSED_DIR

    @property
    def models(self):
        return self.output / "models" if self.demo else BEST_MODEL_DIR.parent

    @property
    def fraction(self):
        return DEMO_FRACTION if self.demo else 1.0

    def prepare(self):
        for directory in (self.processed, self.models, self.output / "metrics", self.output / "figures"):
            directory.mkdir(parents=True, exist_ok=True)


PERIODS = {
    "train": (date(FIRST_YEAR, 1, 1), date(VALIDATION_YEAR - 1, 12, 31)),
    "validation": (date(VALIDATION_YEAR, 1, 1), date(VALIDATION_YEAR, 12, 31)),
    "refit": (date(FIRST_YEAR, 1, 1), date(VALIDATION_YEAR, 12, 31)),
    "test": (date(TEST_YEAR, 1, 1), date.fromisoformat(TEST_END_DATE)),
}


def period_frame(df, period):
    from pyspark.sql import functions as F

    first, last = PERIODS[period]
    return df.filter(F.col("FL_DATE").between(first, last))


def demo_sample(df):
    """Aynı uçuşları CSV ve Parquet üzerinde fiziksel sıradan bağımsız seç."""
    from pyspark.sql import functions as F

    key = F.xxhash64(
        F.to_date("FL_DATE"), "AIRLINE_CODE", F.col("FL_NUMBER").cast("int"),
        "ORIGIN", "DEST", F.col("CRS_DEP_TIME").cast("int"),
    )
    return df.filter(F.pmod(key, F.lit(10000)) < round(10000 * DEMO_FRACTION))


def balanced_weights(counts):
    if set(counts) != {0, 1} or min(counts.values()) <= 0:
        raise ValueError("Eğitim kümesinde iki sınıf da bulunmalı.")
    total = sum(counts.values())
    return {k: total / (2.0 * n) for k, n in counts.items()}


def classification_metrics(tn, fp, fn, tp):
    """Pozitif sınıf, en az 15 dakika geciken uçuşlardır."""
    if not (tp + fn and tn + fp):
        raise ValueError("Değerlendirme için iki sınıf da gerekli.")
    return {
        "Accuracy": (tn + tp) / (tn + fp + fn + tp),
        "Precision_Delay": tp / (tp + fp) if tp + fp else 0.0,
        "Recall_Delay": tp / (tp + fn),
        "F1_Delay": 2 * tp / (2 * tp + fp + fn),
        "TN": tn, "FP": fp, "FN": fn, "TP": tp,
    }


def select_validation(rows):
    """Eşitlikte ilk adayı koru. Yuvarlama yalnızca gösterimde yapılır."""
    if not rows or any(row["period"] != "validation" or
                       not isfinite(row["AUC_ROC"]) for row in rows):
        raise ValueError("Seçim yalnız geçerli doğrulama sonuçlarıyla yapılabilir.")
    return max(rows, key=lambda row: row["AUC_ROC"])
