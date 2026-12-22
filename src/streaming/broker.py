"""Kafka'yı bulur veya başlatır: önce açık olan, sonra Docker, sonra Docker'sız kurulum.

    python -m src.streaming.broker start | stop
"""

import os
import shutil
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass

from src.config import PROJECT_ROOT
from src.streaming.paths import property_text
from src.streaming.power import full_speed
from src.streaming.settings import BOOTSTRAP, HOME, JDK_DIR, KAFKA_DIR, PARTITIONS

DATA_DIR = HOME / "kafka-veri"
PID_FILE = DATA_DIR / "broker.pid"
COMPOSE = PROJECT_ROOT / "docker-compose.yml"
# Türkçe Windows'ta "classic".toUpperCase() "CLASSİC" olur ve Kafka açılmaz.
ENGLISH = ["-Duser.language=en", "-Duser.country=US"]


@dataclass(frozen=True)
class Broker:
    mode: str
    bootstrap: str


def _admin(bootstrap):
    from confluent_kafka.admin import AdminClient
    return AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})


class PartitionEnds:
    """Konunun bölüm sonlarını Kafka'dan doğrudan okur. Spark dursa da çalışır, doktor buradan bakar."""

    def __init__(self, topic, bootstrap=BOOTSTRAP, partitions=PARTITIONS):
        from confluent_kafka import Consumer, TopicPartition
        self._consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "akis-doktoru", "enable.auto.commit": False,
                                   "log_level": 0})
        self._partitions = [TopicPartition(topic, number) for number in range(partitions)]

    def read(self):
        """Bölüm başına mesaj sayısı. Kafka yanıt vermezse None."""
        from confluent_kafka import KafkaException
        try:
            return [self._consumer.get_watermark_offsets(p, timeout=1.0, cached=False)[1] for p in self._partitions]
        except KafkaException:
            return None

    def close(self):
        self._consumer.close()


def port_open(bootstrap):
    host, port = bootstrap.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=1):
            return True
    except OSError:
        return False


def answers(bootstrap, timeout=4):
    from confluent_kafka import KafkaException
    try:
        return bool(_admin(bootstrap).list_topics(timeout=timeout).brokers)
    except KafkaException:
        return False


def _wait(bootstrap, seconds, detail):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        if port_open(bootstrap) and answers(bootstrap):
            return
        time.sleep(0.5)
    raise RuntimeError(f"Kafka {seconds} saniyede açılmadı. {detail}")


# --- Docker ---
def docker_ready():
    if not shutil.which("docker"):
        return False
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=15).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def _start_docker(bootstrap):
    environment = dict(os.environ, YMH421_KAFKA_PORT=bootstrap.rsplit(":", 1)[1])
    done = subprocess.run(["docker", "compose", "-f", str(COMPOSE), "up", "-d"], capture_output=True, text=True,
                          encoding="utf-8", errors="replace", env=environment, timeout=600)
    if done.returncode:
        raise RuntimeError(f"Docker ile Kafka başlatılamadı:\n{done.stderr.strip()[-800:]}")
    _wait(bootstrap, 90, "Ayrıntı için: docker compose logs kafka")


# --- Docker'sız ---
def _java():
    local = JDK_DIR / "bin" / ("java.exe" if os.name == "nt" else "java")
    return str(local) if local.exists() else shutil.which("java")


def native_ready():
    return (KAFKA_DIR / "libs").exists() and _java() is not None


def _start_native(bootstrap):
    host, port = bootstrap.rsplit(":", 1)
    port = int(port)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    logs, config = DATA_DIR / f"gunluk-{port}", DATA_DIR / f"server-{port}.properties"
    config.write_text("\n".join([
        "process.roles=broker,controller", "node.id=1", f"controller.quorum.voters=1@{host}:{port + 1}",
        f"listeners=PLAINTEXT://{host}:{port},CONTROLLER://{host}:{port + 1}",
        f"advertised.listeners=PLAINTEXT://{host}:{port}", "controller.listener.names=CONTROLLER",
        "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT", f"log.dirs={property_text(logs.as_posix())}",
        f"num.partitions={PARTITIONS}", "offsets.topic.replication.factor=1",
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
        "group.initial.rebalance.delay.ms=0",
        # Windows açık dosyayı silemez. Eski parça temizliği Kafka'yı çökerteceği için kapalıdır.
        "log.retention.ms=-1", "log.cleaner.enable=false",
        # Windows dizin dosyalarını önden ayırır. Varsayılan 10 MB, koşu başına yüzlerce MB tutardı.
        "log.index.size.max.bytes=1048576", "offsets.topic.num.partitions=4", "",
    ]), encoding="utf-8")
    java = [_java(), *ENGLISH, "-cp", os.pathsep.join([str(KAFKA_DIR / "libs" / "*"), str(KAFKA_DIR / "config")])]
    if not (logs / "meta.properties").exists():
        cluster = subprocess.run([*java, "kafka.tools.StorageTool", "random-uuid"], capture_output=True, text=True,
                                 errors="replace", timeout=60)
        name = cluster.stdout.split()[-1] if cluster.stdout.split() else uuid.uuid4().hex[:22]
        done = subprocess.run([*java, "kafka.tools.StorageTool", "format", "-t", name, "-c", str(config)],
                              capture_output=True, text=True, errors="replace", timeout=60)
        if done.returncode:
            raise RuntimeError(f"Kafka deposu hazırlanamadı:\n{done.stderr[-800:]}")
    log4j = f"-Dlog4j.configuration={(KAFKA_DIR / 'config' / 'log4j.properties').as_uri()}"
    command = [java[0], "-Xms128m", "-Xmx512m", f"-Dkafka.logs.dir={DATA_DIR.as_posix()}", log4j, *java[1:],
               "kafka.Kafka", str(config)]
    output = open(DATA_DIR / "broker.log", "w", encoding="utf-8")
    # Defter kapansa da Kafka açık kalsın diye ayrı süreç olarak başlatılır.
    detached = dict(creationflags=0x00000008 | 0x00000200 | 0x08000000) if os.name == "nt" else dict(start_new_session=True)
    process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, **detached)
    PID_FILE.write_text(str(process.pid), encoding="utf-8")
    full_speed([process.pid])
    _wait(bootstrap, 60, f"Günlük: {DATA_DIR / 'broker.log'}")


def stop_broker():
    """Yalnız bu projenin başlattığı Kafka'yı kapat."""
    import psutil

    if PID_FILE.exists():
        try:
            process = psutil.Process(int(PID_FILE.read_text()))
            if "kafka.Kafka" in process.cmdline():
                process.terminate()
                process.wait(20)
        except (psutil.NoSuchProcess, psutil.TimeoutExpired, ValueError):
            pass
        PID_FILE.unlink(missing_ok=True)
    elif docker_ready():
        subprocess.run(["docker", "compose", "-f", str(COMPOSE), "stop"], capture_output=True, timeout=60)


def ensure_broker(mode="auto", bootstrap=BOOTSTRAP):
    """mode: auto, docker veya native."""
    if port_open(bootstrap):
        if answers(bootstrap):
            return Broker("açık", bootstrap)
        raise RuntimeError(
            f"{bootstrap} portunu başka bir program kullanıyor. Onu kapatın veya farklı bir port seçin: "
            "YMH421_KAFKA=127.0.0.1:9192 ortam değişkenini tanımlayıp yeniden başlatın.")
    if mode in ("auto", "docker") and docker_ready():
        _start_docker(bootstrap)
        return Broker("docker", bootstrap)
    if mode in ("auto", "native") and native_ready():
        _start_native(bootstrap)
        return Broker("docker'sız", bootstrap)
    raise RuntimeError("Kafka bulunamadı. Docker Desktop'ı açın veya Docker'sız kurulum için şunu çalıştırın:\n"
                       "  python -m src.streaming.setup_env")


def create_topics(names, bootstrap=BOOTSTRAP, partitions=PARTITIONS):
    """Konular silinmez, her koşu yeni ad kullanır. Mesaj damgaları 2023'e ait olduğundan süreye bağlı silme kapalıdır."""
    from confluent_kafka.admin import NewTopic

    admin = _admin(bootstrap)
    settings = {"retention.ms": "-1", "message.timestamp.type": "CreateTime"}
    requests = admin.create_topics([NewTopic(name, partitions, 1, config=settings) for name in names], operation_timeout=20)
    for future in requests.values():
        future.result()


if __name__ == "__main__":
    if sys.argv[1:] == ["stop"]:
        stop_broker()
        print("Kafka kapalı" if not port_open(BOOTSTRAP) else f"{BOOTSTRAP} hâlâ açık, bu projenin başlattığı Kafka değil")
    elif sys.argv[1:] in ([], ["start"]):
        print("Kafka:", ensure_broker())
    else:
        raise SystemExit(__doc__)
