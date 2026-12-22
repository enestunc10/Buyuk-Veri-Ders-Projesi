"""Akış doktoru: belirtiyi değil nedeni söylemeli, sağlıklı akışta susmalı. Kafka ve Spark gerektirmez."""

import unittest

import numpy as np

from src.streaming.doctor import CAUSES, Doctor

TICK = 0.5


class Patient:
    """Doktorun gördüğü ölçümleri üreten yapay akış. Olağan hâli gerçek koşudakine benzer."""

    def __init__(self, seed=0, partitions=4):
        self.rng, self.now, self.doctor = np.random.default_rng(seed), 0.0, Doctor(beat_s=0.25)
        self.ends = np.zeros(partitions, dtype=int)
        self.seen = self.bad = self.read = self.batch = 0
        self.timing, self.answers = None, []

    def live(self, seconds, rate=45.0, hot=0.0, broken=0.0, compute=0.7, write=0.95, reading=True, kafka=True, slots=True,
             stuck=None):
        """hot: saniyede yalnız 1. bölüme düşen fazladan mesaj. broken: saniyede bozuk mesaj.
        reading: Spark ilerliyor mu? kafka: Kafka yanıt veriyor mu? slots: dilim kapanıyor mu?
        stuck: bitmeyen iş, "hesap" veya "yazma"."""
        for step in range(int(seconds / TICK)):
            self.now += TICK
            new = self.rng.poisson((rate + broken) * TICK / len(self.ends), len(self.ends))
            new[1] += int(hot * TICK)
            self.ends = self.ends + new
            wrong = self.rng.poisson(broken * TICK) if broken else int(self.rng.random() < 0.05)
            self.seen, self.bad = self.seen + int(new.sum()), self.bad + min(wrong, int(new.sum()))
            if reading:
                self.read = int(self.ends.sum()) - int(new.sum())
            if reading and slots and round(self.now / TICK) % 7 == 0:  # yaklaşık 3,5 saniyede bir dilim kapanır
                self.batch += 1
                noise = self.rng.uniform(0.8, 1.25, 2)
                self.timing = dict(batch=self.batch, compute=compute * noise[0], write=write * noise[1])
            ends = self.ends.tolist() if kafka else None
            self.answers.append(self.doctor.look(self.now, ends, self.read, self.seen, self.bad, self.timing,
                                                  (stuck, (step + 1) * TICK) if stuck else None))
        return self.answers[-1]


def diagnosed(answers):
    return [a["cause"] for a in answers if a["state"] == "hasta"]


class DoctorTests(unittest.TestCase):
    def test_healthy_stream_is_left_alone(self):
        for seed in range(5):
            patient = Patient(seed)
            patient.live(120)
            patient.live(60, rate=90)                                 # sabah uçuşları artar, bu hastalık değildir
            self.assertEqual(diagnosed(patient.answers), [], f"tohum {seed}")

    def check(self, cause, **illness):
        for seed in range(5):
            patient = Patient(seed)
            patient.live(40)
            began = len(patient.answers)
            patient.live(14, **illness)
            found = diagnosed(patient.answers[began:])
            self.assertTrue(found, f"{cause} fark edilmedi, tohum {seed}")
            self.assertEqual(set(found), {cause}, f"tohum {seed}")
            after = patient.live(20)
            self.assertEqual(after["state"], "sağlıklı", f"iyileşme görülmedi, tohum {seed}")
            self.assertEqual([e["cause"] for e in patient.doctor.log], [cause])

    def test_silent_producer(self):
        self.check("sessiz", rate=0.0)

    def test_flood(self):
        self.check("sel", rate=3600.0)

    def test_numbers_are_written_in_turkish(self):
        patient = Patient()
        patient.live(40)
        self.assertRegex(patient.live(10, rate=3600.0)["evidence"], r"^Saniyede 3\.\d{3} mesaj geliyor, olağanın \d+ katı")

    def test_hot_partition_is_not_called_a_flood(self):
        self.check("dengesiz", hot=2300.0)

    def test_broken_schema_is_not_called_a_flood(self):
        self.check("bozuk", broken=230.0)

    def test_slow_storage(self):
        self.check("yavas", write=4.0)

    def test_slow_storage_on_a_slow_computer(self):
        for seed in range(5):
            patient = Patient(seed)
            patient.live(40, compute=1.5, write=2.0)
            patient.live(4, compute=1.5, write=7.0)                   # arıza boyunca tek yığın bitebilir
            self.assertEqual(set(diagnosed(patient.answers)), {"yavas"}, f"tohum {seed}")

    def test_storage_is_blamed_while_the_write_is_still_running(self):
        # Yazma bitmeden süre bilinmez. Doktor süren işin ne kadar uzadığına bakar, "Spark ilerlemiyor" demez.
        patient = Patient()
        patient.live(40)
        patient.live(20, reading=False, stuck="yazma")
        self.assertEqual(set(diagnosed(patient.answers)), {"yavas"})
        first = next(i for i, a in enumerate(patient.answers) if a["cause"]) * TICK - 40
        self.assertLess(first, 6)

    def test_slow_computation(self):
        self.check("hesap", compute=3.5)

    def test_one_slow_slot_is_a_hiccup_not_an_illness(self):
        for hiccup in (dict(compute=3.5), dict(write=2.6)):
            patient = Patient()
            patient.live(42)
            patient.live(3.5, **hiccup)
            patient.live(30)
            self.assertEqual(diagnosed(patient.answers), [], hiccup)

    def test_frozen_spark(self):
        patient = Patient()
        patient.live(40)
        patient.live(20, reading=False, stuck="hesap")
        self.assertEqual(set(diagnosed(patient.answers)), {"takildi"})
        self.assertEqual(patient.live(10)["state"], "sağlıklı")

    def test_dead_kafka_is_blamed_before_everything_that_waits_for_it(self):
        patient = Patient()
        patient.live(40)
        patient.live(20, rate=0.0, reading=False, kafka=False)
        self.assertEqual(set(diagnosed(patient.answers)), {"kafka"})

    def test_the_earliest_broken_link_is_blamed(self):
        # Sel hesabı ve yazmayı da yavaşlatır. Suçlu en baştaki halkadır.
        patient = Patient()
        patient.live(40)
        patient.live(14, rate=20_000.0, compute=6.0, write=5.0)
        self.assertEqual(patient.answers[-1]["cause"], "sel")

    def test_new_trouble_closer_to_the_source_replaces_the_diagnosis(self):
        # Bilgisayar uzun süre yavaşsa hasta zaten yatıyordur. Üstüne gelen sel yine de fark edilmelidir.
        patient = Patient()
        patient.live(40)
        self.assertEqual(patient.live(20, compute=3.5)["cause"], "hesap")
        self.assertEqual(patient.live(8, compute=3.5, rate=3600.0)["cause"], "sel")
        self.assertEqual(patient.live(40, compute=3.5)["cause"], "hesap")
        self.assertEqual(patient.live(20)["state"], "sağlıklı")
        self.assertEqual([e["cause"] for e in patient.doctor.log], ["hesap", "sel", "hesap"])

    def test_aftermath_of_a_flood_is_not_a_second_illness(self):
        patient = Patient()
        patient.live(40)
        patient.live(10, rate=3600.0)
        patient.live(9, compute=3.5)                                  # biriken mesajlar bir süre hesabı uzatır
        self.assertEqual(patient.live(20)["state"], "sağlıklı")
        self.assertEqual([e["cause"] for e in patient.doctor.log], ["sel"])

    def test_waiting_for_a_slow_spark_is_not_a_silent_producer(self):
        # Spark çok geride kalınca üretici bilerek bekler. Kuyruk doluyken sessizlik üreticinin suçu değildir.
        patient = Patient()
        patient.live(40)
        patient.live(4, rate=600.0, reading=False)
        patient.live(8, rate=0.0, reading=False)
        self.assertNotIn("sessiz", diagnosed(patient.answers))

    def test_every_answer_shows_the_eliminated_causes(self):
        patient = Patient()
        patient.live(40)
        answer = patient.live(14, write=4.0)
        checks = {c["cause"]: c for c in answer["checks"]}
        self.assertEqual(set(checks), set(CAUSES))
        self.assertEqual([c for c, row in checks.items() if row["guilty"]], ["yavas"])
        self.assertGreater(checks["yavas"]["now"], checks["yavas"]["limit"])
        self.assertRegex(answer["evidence"], r"yazma \d,\d sn sürüyor")
        self.assertTrue(answer["advice"])

    def test_nothing_is_claimed_before_the_patient_is_known(self):
        patient = Patient()
        self.assertEqual(patient.live(1)["state"], "muayene")

    def test_input_is_judged_even_before_the_first_slot_closes(self):
        # Yavaş bilgisayarda ilk dilimler geç kapanır. Süreler bilinmese de girdi muayene edilir.
        patient = Patient()
        patient.live(12, slots=False)
        answer = patient.live(6, rate=3600.0, slots=False)
        self.assertEqual(answer["cause"], "sel")
        self.assertIsNone({c["cause"]: c for c in answer["checks"]}["yavas"]["limit"])

    def test_finished_stream_is_not_ill(self):
        patient = Patient()
        patient.live(40)
        patient.doctor.discharge()
        self.assertEqual(patient.live(20, rate=0.0)["state"], "bitti")


if __name__ == "__main__":
    unittest.main()
