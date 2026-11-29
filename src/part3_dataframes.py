# %% [markdown]
# # Partie 3 — Spark SQL et DataFrames
# Même analyse qu'en Partie 2, avec l'API structurée (optimiseur Catalyst + moteur Tungsten).

# %%
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, TimestampType)
from common import get_spark, LAKE, timed, record_timing, load_timings

spark = get_spark("SaaS-Part3-DataFrames")
sc = spark.sparkContext

# %% [markdown]
# ## 1. Lecture avec schéma EXPLICITE (aucune inférence = pas de 1re passe sur les données, types garantis)

# %%
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])
restaurants_schema = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

orders = spark.read.schema(orders_schema).json(f"{LAKE}/bronze/history/orders_history.jsonl")
restaurants = spark.read.schema(restaurants_schema).json(f"{LAKE}/bronze/reference/restaurants.json")

orders.printSchema()
orders.show(5, truncate=False)
print("orders :", orders.count(), "lignes | restaurants :", restaurants.count(), "lignes")

# %% [markdown]
# ## 2. CA par ville — API DataFrame puis SQL (résultats identiques à la Partie 2)

# %%
def ca_df():
    return (orders.filter(F.col("status") == "DELIVERED")
                  .groupBy("city")
                  .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
                       F.count("*").alias("nb_livrees"))
                  .orderBy(F.desc("ca_mad"))
                  .collect())

res_df, t_df = timed("DF   CA par ville (API DataFrame)", ca_df)
record_timing("df_ca_par_ville", t_df)

orders.createOrReplaceTempView("orders")
restaurants.createOrReplaceTempView("restaurants")

def ca_sql():
    return spark.sql("""
        SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad, COUNT(*) AS nb_livrees
        FROM orders
        WHERE status = 'DELIVERED'
        GROUP BY city
        ORDER BY ca_mad DESC
    """).collect()

res_sql, t_sql = timed("SQL  CA par ville (spark.sql)", ca_sql)
record_timing("sql_ca_par_ville", t_sql)
assert [tuple(r) for r in res_df] == [tuple(r) for r in res_sql]
spark.sql("""SELECT city, ROUND(SUM(amount_mad),2) AS ca_mad FROM orders
             WHERE status='DELIVERED' GROUP BY city ORDER BY ca_mad DESC""").show()

# %% [markdown]
# ## 3. Jointure avec le référentiel : CA par catégorie et par ville

# %%
delivered = orders.filter(F.col("status") == "DELIVERED")
joined = delivered.join(
    restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"), "category"),
    on="restaurant_id", how="left")

ca_cat_ville = (joined.groupBy("city", "category")
                      .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
                           F.count("*").alias("nb_livrees"))
                      .orderBy("city", F.desc("ca_mad")))
ca_cat_ville.show(20, truncate=False)
print("Commandes sans restaurant correspondant :", joined.filter(F.col("category").isNull()).count())

# %% [markdown]
# ## 4. UDF `distance_band` vs `when/otherwise`
# court < 2 km ; moyen de 2 à 5 km ; long > 5 km.

# %%
from pyspark.sql.functions import udf

@udf(returnType=StringType())
def distance_band_udf(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    if d <= 5:
        return "moyen"
    return "long"

def distance_band_native(col):
    return (F.when(col.isNull(), F.lit(None))
             .when(col < 2, "court")
             .when(col <= 5, "moyen")
             .otherwise("long"))

with_udf = orders.withColumn("distance_band", distance_band_udf("distance_km"))
with_native = orders.withColumn("distance_band", distance_band_native(F.col("distance_km")))

# `noop` force le calcul complet sans écriture : on mesure uniquement la transformation
_, t_udf = timed("UDF Python distance_band", lambda: with_udf.write.format("noop").mode("overwrite").save())
_, t_native = timed("when/otherwise distance_band", lambda: with_native.write.format("noop").mode("overwrite").save())
record_timing("df_udf_distance_band", t_udf)
record_timing("df_when_distance_band", t_native)
print(f"-> la version native est {t_udf / t_native:.1f}x plus rapide")

assert with_udf.exceptAll(with_native).count() == 0, "les deux versions doivent donner le même résultat"
with_native.groupBy("distance_band").count().show()

# %% [markdown]
# Comparer les plans : l'UDF introduit un nœud **BatchEvalPython** (sérialisation JVM <-> processus Python,
# ligne par ligne), opaque pour Catalyst ; `when/otherwise` devient un `CASE WHEN` évalué dans la JVM
# (génération de code Tungsten), sans aller-retour Python.

# %%
print("=== UDF ===");   with_udf.select("distance_band").explain()
print("=== NATIF ==="); with_native.select("distance_band").explain()

# %% [markdown]
# ## 5. Couche Silver : nettoyé, dédoublonné, enrichi -> Parquet partitionné par `city`

# %%
silver = (orders
          .filter(F.col("order_id").isNotNull() & F.col("amount_mad").isNotNull() & (F.col("amount_mad") >= 0))
          .dropDuplicates(["order_id", "status"])                       # ~2 % de doublons du producteur
          .join(restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"), "category"),
                on="restaurant_id", how="left")
          .withColumn("distance_band", distance_band_native(F.col("distance_km")))
          .withColumn("event_date", F.to_date("event_time")))

SILVER = f"{LAKE}/silver/orders_history"
silver.write.mode("overwrite").partitionBy("city").parquet(SILVER)

check = spark.read.parquet(SILVER)
print("Lignes Silver :", check.count(), "| brutes :", orders.count())
check.groupBy("city").count().orderBy(F.desc("count")).show()
print("Partitions physiques lues :", check.rdd.getNumPartitions())

# %% [markdown]
# Vérifier dans MinIO (console http://localhost:9001, ou) :
# `docker compose run --rm mc -c "mc ls --recursive local/lake/silver/"`  -> un dossier `city=...` par ville.

# %% [markdown]
# ## 6. `explain(True)` sur la jointure : plan logique, plan optimisé (Catalyst), plan physique

# %%
def build_query():
    return (orders.filter(F.col("status") == "DELIVERED")
                  .join(restaurants.select("restaurant_id", "category"), "restaurant_id")
                  .groupBy("city", "category")
                  .agg(F.sum("amount_mad").alias("ca_mad")))

build_query().explain(True)

# %% [markdown]
# **À repérer dans la sortie** : `Parsed Logical Plan` -> `Analyzed Logical Plan` -> `Optimized Logical Plan`
# (filtre `status = DELIVERED` poussé vers la source, projection des seules colonnes utiles = *column pruning*)
# -> `Physical Plan` avec `BroadcastHashJoin` (restaurants = 200 lignes < `autoBroadcastJoinThreshold` de 10 Mo).
#
# Forcer l'autre stratégie pour la comparer :

# %%
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")      # interdit le broadcast
spark.conf.set("spark.sql.adaptive.enabled", "false")             # AQE pourrait rebasculer en broadcast
print("=== SortMergeJoin forcé ===")
build_query().explain()      # nouveau DataFrame : un plan déjà calculé ignore les changements de conf
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.enabled", "true")

# %% [markdown]
# ## 7. Comparaison RDD vs DataFrame vs SQL (temps mesurés en Parties 2 et 3)

# %%
tm = load_timings()
print(f"{'Mesure':<28}{'Temps (s)':>10}")
for k in ["rdd_ca_par_ville", "df_ca_par_ville", "sql_ca_par_ville",
          "df_udf_distance_band", "df_when_distance_band"]:
    print(f"{k:<28}{tm.get(k, float('nan')):>10.3f}")

# %% [markdown]
# **Captures à faire** : sortie de `explain(True)` ; Spark UI -> onglet *SQL / DataFrame* (graphe du plan, `Exchange`,
# `BroadcastExchange`) ; onglet *Jobs/Stages* ; `mc ls --recursive local/lake/` (dossiers `city=` en Silver).
