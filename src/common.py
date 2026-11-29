"""Utilitaires partagés par les scripts / notebooks (Parties 1 à 3)."""
import json
import os
import time

from pyspark.sql import SparkSession

SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
LAKE = os.getenv("LAKE_URI", "s3a://lake")            # s3a://lake (MinIO) ; file:///tmp/lake pour un test local
RESULTS_DIR = os.getenv("RESULTS_DIR", "results")


def get_spark(app_name: str) -> SparkSession:
    """SparkSession connectée au Master standalone. Ici, le notebook Jupyter est le DRIVER."""
    builder = SparkSession.builder.master(SPARK_MASTER).appName(app_name)
    if SPARK_MASTER.startswith("spark://"):
        builder = (
            builder
            # Les executors (dans les conteneurs workers) doivent pouvoir rappeler le driver :
            .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "jupyter"))
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.driver.port", "7001")
            .config("spark.blockManager.port", "7002")
            .config("spark.ui.port", "4040")
        )
    return builder.getOrCreate()


def timed(label: str, fn, repeat: int = 3):
    """Exécute fn() `repeat` fois, retourne (résultat, meilleur temps en s) et l'affiche."""
    best, result = float("inf"), None
    for _ in range(repeat):
        t0 = time.perf_counter()
        result = fn()
        best = min(best, time.perf_counter() - t0)
    print(f"[timing] {label:<38s} {best:7.3f} s  (meilleur de {repeat})")
    return result, best


def record_timing(name: str, seconds: float):
    """Mémorise un temps dans results/timings.json pour la comparaison RDD vs DataFrame du rapport."""
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, "timings.json")
    data = json.load(open(path)) if os.path.exists(path) else {}
    data[name] = round(seconds, 3)
    json.dump(data, open(path, "w"), indent=2, ensure_ascii=False)


def load_timings() -> dict:
    path = os.path.join(RESULTS_DIR, "timings.json")
    return json.load(open(path)) if os.path.exists(path) else {}
