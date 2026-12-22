"""Karne: sonuçlar geldikçe iki modelin başarısını sabit bellekle ölçer."""

import numpy as np

BINS = 1000
MODELS = ("donmus", "canli")


def roc_auc(positive, negative):
    """Skor kutularındaki sayımlardan ROC-AUC. Aynı kutudaki çiftler yarım sayılır."""
    if not positive.sum() or not negative.sum():
        return None
    below = np.cumsum(negative) - negative
    return float((positive * (below + negative / 2)).sum() / (positive.sum() * negative.sum()))


class Scorecard:
    """Her model için skor kutusu, alarm ve etiket sayımları. Toplanabilir olduğundan yığın yığın büyür."""

    def __init__(self):
        self.counts = {model: np.zeros((2, 2, BINS), dtype="int64") for model in MODELS}  # etiket, alarm, kutu
        self.expected = dict.fromkeys(MODELS, 0.0)

    def add(self, rows):
        """rows: (model, kutu, alarm, etiket, uçuş sayısı, olasılıkların toplamı)"""
        for model, score_bin, alert, label, count, expected in rows:
            self.counts[model][int(label), int(alert), int(score_bin)] += int(count)
            self.expected[model] += float(expected)

    def summary(self):
        result = {}
        for model, table in self.counts.items():
            (_, false_alerts), (missed, caught) = table.sum(axis=2).tolist()
            delayed, alerts = missed + caught, caught + false_alerts
            result[model] = dict(
                n=int(table.sum()), delayed=delayed, expected=self.expected[model], caught=caught, alerts=alerts,
                recall=caught / delayed if delayed else None, precision=caught / alerts if alerts else None,
                roc_auc=roc_auc(table[1].sum(axis=0), table[0].sum(axis=0)))
        return result

    def to_dict(self):
        """Yalnız dolu kutular saklanır."""
        return {model: dict(expected=self.expected[model],
                            cells=[[int(b), int(a), int(y), int(table[y, a, b])] for y, a, b in np.argwhere(table)])
                for model, table in self.counts.items()}

    @classmethod
    def from_dict(cls, data):
        card = cls()
        for model, saved in data.items():
            card.add([(model, *cell, 0.0) for cell in saved["cells"]])
            card.expected[model] = saved["expected"]
        return card
