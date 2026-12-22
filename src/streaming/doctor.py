"""Akış doktoru: Kafka → Spark hattının kendi sağlığını izler, bozulunca kök nedenini söyler.

Üç adımla çalışır: belirti, aday nedenler, karar. Gecikme bir belirtidir, neden değildir. Hat boyunca kaynağa doğru yürünür ve
olağan dışına çıkan ilk halka suçlanır: selin yavaşlattığı yazma, depolamanın suçu değildir.
Doktor Spark'ın içinde çalışmaz. Hasta donduğunda da konuşabilmelidir.
"""

from collections import deque
from statistics import median

import numpy as np

WINDOW_S = 3.0           # ölçümler son bu kadar saniyeye bakar
EXAM_S = 6.0             # bu süre geçmeden teşhis konmaz
KNOWN_SLOTS = 3          # hesap ve yazma süresi, bu kadar dilim görülmeden yargılanmaz
SILENCE_S, FROZEN_S = 3.0, 12.0
TOO_FAST = 5.0           # gelen mesaj olağanın bu katını aşarsa
TOO_SLOW = 2.5           # süre, art arda iki dilimde olağanın bu katını aşarsa
FAR_TOO_SLOW = 2.8       # yazma, tek dilimde bile olsa bu katı ve ayrıca 2,5 saniyeyi aşarsa
ONE_SIDED = 0.7          # fazlalığın bu kadarı tek bölümdeyse
BROKEN = 0.10            # mesajların bu kadarı bozuksa
CONFIRM, RECOVER = 2, 4  # üst üste kaç bakışta teşhis konur, kaç bakışta iyileşti denir
AFTERMATH_S = 15.0       # neden geçtikten sonra bu süre içindeki yavaşlık, onun artçısı sayılır

# Kaynaktan çıktıya doğru. Sıra önemlidir, ilk bozulan suçlanır.
CAUSES = {
    "kafka": dict(
        title="Kafka yanıt vermiyor", stage="Kafka", what="yanıtsız geçen süre", unit="sn",
        evidence="Kafka {now:.0f} saniyedir yanıt vermiyor. Üretici de Spark da onu bekliyor.",
        advice="Kafka'yı yeniden başlatın. Mesajlar diskte durur, akış kaldığı yerden sürer."),
    "sessiz": dict(
        title="Üretici sustu", stage="Üretici", what="son mesajdan bu yana", unit="sn",
        evidence="{now:.0f} saniyedir Kafka'ya tek mesaj gelmedi, saat mesajı bile yok. Spark gelenlerin hepsini okudu.",
        advice="Spark'ı yeniden başlatmayın, sorun onda değil. Üreticinin bağlantısına bakın."),
    "bozuk": dict(
        title="Bozuk veri", stage="Üretici", what="şemaya uymayan mesaj", unit="%",
        evidence="Yeni mesajların %{now:.0f} kadarı şemaya uymuyor. Olağanı %1'in altında.",
        advice="Üreticinin son sürümündeki şema değişikliğini geri alın. Bozuklar karantinada, sonuçlara karışmadı."),
    "dengesiz": dict(
        title="Dengesiz bölüm", stage="Kafka", what="fazlalığın tek bölümdeki payı", unit="%",
        evidence="Fazla mesajların %{now:.0f} kadarı tek bölümde. Bir işçi çalışıyor, ötekiler boş bekliyor.",
        advice="Mesaj anahtarını değiştirin. İşçi eklemek işe yaramaz, çünkü bir bölümü tek işçi okur."),
    "sel": dict(
        title="Mesaj seli", stage="Kafka", what="saniyede gelen mesaj", unit="",
        evidence="Saniyede {now:,.0f} mesaj geliyor, olağanın {fold:.0f} katı. Bölümlere eşit dağılmış.",
        advice="Üreticinin yeniden gönderme ayarına bakın. Kopyalar atılıyor. Sürerse bölüm ve işçi ekleyin."),
    "takildi": dict(
        title="Spark ilerlemiyor", stage="Spark", what="son yığından bu yana", unit="sn",
        evidence="Mesajlar geliyor, ama {now:.0f} saniyedir hiçbir yığın bitmedi.",
        advice="Spark günlüğüne bakın. Sorgu aynı kontrol noktasından açılırsa kaldığı yerden sürer."),
    "hesap": dict(
        title="Hesap yavaşladı", stage="Spark", what="dilim başına hesap", unit="sn",
        evidence="Girdi olağan, ama hesap {now:.1f} sn sürüyor. Olağanı {usual:.1f} sn.",
        advice="Başka bir program işlemciyi dolduruyor olabilir. Sürerse çekirdek ekleyin."),
    "yavas": dict(
        title="Yavaş depolama", stage="Çıktı", what="dilim başına yazma", unit="sn",
        evidence="Girdi ve hesap olağan, ama yazma {now:.1f} sn sürüyor. Olağanı {usual:.1f} sn.",
        advice="Diske veya hedef sisteme bakın. İşçi eklemek bunu hızlandırmaz."),
}


class Number(float):
    """Türkçe yazılan sayı: ondalık virgül, binlik nokta."""

    def __format__(self, spec):
        return super().__format__(spec).translate(str.maketrans(",.", ".,"))


class Doctor:
    """look() yarım saniyede bir ölçüm alır. Deney masasının verdiği arızayı bilmez, yalnız belirtileri görür."""

    def __init__(self, beat_s=0.25):
        self.patience = max(SILENCE_S, 8 * beat_s)        # saat mesajı en az beat_s saniyede bir gelir
        self.beat_s, self.rate, self.samples = beat_s, None, deque()
        self.durations = {"hesap": deque(maxlen=25), "yavas": deque(maxlen=25)}
        self.log, self.episode = [], None                 # biten hastalıklar ve süren hastalık
        self._began = self._arrived = self._advanced = self._answered = self._batch = None
        self._latest, self._previous, self._learned = {}, {}, True
        self._read, self._suspect, self._streak, self._clear, self._finished = -1, None, 0, 0, False

    def discharge(self):
        """Akış kendiliğinden bitti. Sessizlik artık hastalık değildir."""
        self._finished = True

    # 1. Belirtiler
    def _measure(self, now, ends, read, seen, bad, timing, running):
        if self._began is None:
            self._began = self._arrived = self._advanced = self._answered = now
        if ends is not None:
            self._answered = now
        ends = np.array(ends, float) if ends is not None else self.samples[-1][1] if self.samples else np.zeros(1)
        if not self.samples or ends.sum() > self.samples[-1][1].sum():
            self._arrived = now
        if read != self._read:
            self._read, self._advanced = read, now
        self.samples.append((now, ends, seen, bad))
        while len(self.samples) > 2 and now - self.samples[1][0] >= WINDOW_S:
            self.samples.popleft()
        if timing and timing["batch"] != self._batch:
            self._batch, self._learned = timing["batch"], False
            self._previous, self._latest = self._latest, dict(hesap=timing["compute"], yavas=timing["write"])
        then, old, old_seen, old_bad = self.samples[0]
        new, span = ends - old, max(now - then, 1e-9)
        return dict(new=new, span=span, rate=new.sum() / span, waiting=ends.sum() - read, broken=bad - old_bad,
                    broken_share=(bad - old_bad) / max(seen - old_seen, 1), silent=now - self._arrived,
                    frozen=now - self._advanced, unanswered=now - self._answered,
                    writing=running[1] if running and running[0] == "yazma" else 0.0)

    # 2. Aday nedenler: her birinin olağanı, şimdisi, sınırı
    def _examine(self, v):
        usual_rate, partitions = self.rate or 1.0, len(v["new"])
        surplus = np.maximum(v["new"] - usual_rate * v["span"] / partitions, 0)
        flood = v["rate"] > max(TOO_FAST * usual_rate, usual_rate + 200)
        share = surplus.max() / surplus.sum() if flood else 1 / partitions
        found = {
            "kafka": (0.0, v["unanswered"], SILENCE_S, True),
            # Kuyruk doluysa üretici Spark'ı bekliyordur. Bu sessizlik onun suçu değildir.
            "sessiz": (self.beat_s, v["silent"], self.patience, v["waiting"] < 100),
            "bozuk": (1.0, 100 * v["broken_share"], 100 * BROKEN, v["broken"] >= 20),
            "dengesiz": (100 / partitions, 100 * share, 100 * ONE_SIDED, flood),
            "sel": (usual_rate, v["rate"], max(TOO_FAST * usual_rate, usual_rate + 200), True),
            "takildi": (self.beat_s, v["frozen"], FROZEN_S, v["waiting"] > 0 and not v["writing"]),
        }
        for name, past in self.durations.items():
            known = len(past) >= KNOWN_SLOTS
            usual = median(past) if known else None
            limit = max(TOO_SLOW * usual, usual + 1.0) if known else None
            now = self._latest.get(name)
            if known and name == "yavas":
                now = max(now, v["writing"])  # süren yazma bitmeden de uzadığı görülür
            # Tek yavaş dilim bir aksaklık olabilir (çöp toplama, virüs taraması). Hastalık demek için yinelenmesi beklenir.
            repeated = known and (self._previous.get(name, 0) > limit
                                  or name == "yavas" and now > max(FAR_TOO_SLOW * usual, usual + 2.5))
            found[name] = (usual, now, limit, repeated)
        checks = []
        for name, text in CAUSES.items():
            usual, now, limit, possible = found[name]
            numbers = zip(("usual", "now", "limit"), (usual, now, limit))
            checks.append(dict(cause=name, **{k: text[k] for k in ("title", "stage", "what", "unit")},
                               **{k: None if v is None else round(float(v), 2) for k, v in numbers},
                               guilty=bool(possible and now > limit)))
        return checks

    def _learn(self, v):
        """Olağan değerler yalnız sağlıklı anlarda güncellenir. Hastalık, hastanın olağanı sayılmaz."""
        self.rate = v["rate"] if not self.rate else self.rate + 0.03 * (v["rate"] - self.rate)
        if not self._learned:
            self._learned = True
            for name, value in self._latest.items():
                self.durations[name].append(value)

    # 3. Karar
    def look(self, now, ends, read, seen, bad, timing, running=None):
        """ends: Kafka'daki bölüm sonları, yanıt yoksa None. read: motorun okuduğu mesaj sayısı.
        seen, bad: gözcünün saydığı bütün ve bozuk mesajlar. timing: motorun son dilimdeki hesap ve yazma süresi.
        running: motorun o an sürdürdüğü iş, ("hesap" veya "yazma", kaç saniyedir)."""
        vitals = self._measure(now, ends, read, seen, bad, timing, running)
        if self._finished:
            return self._answer("bitti", now)
        if now - self._began < EXAM_S:
            self._learn(vitals)
            return self._answer("muayene", now)
        checks = self._examine(vitals)
        guilty = next((check for check in checks if check["guilty"]), None)
        name = guilty["cause"] if guilty else None
        self._streak = self._streak + 1 if name == self._suspect else 1
        self._suspect, self._clear = name, 0 if guilty else self._clear + 1
        confirmed = guilty is not None and self._streak >= CONFIRM and not self._is_aftermath(name, now)
        if self.episode and (self._clear >= RECOVER or confirmed and name != self.episode["cause"]):
            self.log.append(dict(self.episode, end=now))
            self.episode = None
        if guilty is None and self.episode is None:
            self._learn(vitals)
        elif confirmed and self.episode is None:
            self.episode = dict(cause=name, title=guilty["title"], since=now)
        if guilty and self.episode and self.episode["cause"] == name:
            usual = max(guilty["usual"], 0.01)
            self.episode.update(seen=now, evidence=CAUSES[name]["evidence"].format(
                now=Number(guilty["now"]), usual=Number(usual), fold=Number(guilty["now"] / usual)))
        return dict(self._answer("hasta" if self.episode else "sağlıklı", now, checks), waiting=int(max(vitals["waiting"], 0)))

    def _is_aftermath(self, name, now):
        """Kaynağa yakın bir neden yeni geçtiyse, hattın ilerisindeki yavaşlık onun artçısıdır, yeni hastalık değildir."""
        order, recent = list(CAUSES), self.episode or (self.log[-1] if self.log else None)
        return bool(recent) and order.index(name) > order.index(recent["cause"]) and now - recent["seen"] < AFTERMATH_S

    def _answer(self, state, now, checks=()):
        answer = dict(state=state, cause=None, title="", stage="", evidence="", advice="", seconds=0.0, checks=list(checks),
                      last=[dict(title=e["title"], seconds=round(e["end"] - e["since"], 1)) for e in self.log[-1:]])
        if self.episode:
            cause = CAUSES[self.episode["cause"]]
            answer.update(cause=self.episode["cause"], title=cause["title"], stage=cause["stage"], advice=cause["advice"],
                          evidence=self.episode["evidence"], seconds=round(now - self.episode["since"], 1))
        return answer
