# %% [markdown]
# # Partie 2 — Traitement batch avec SparkCore (RDD)
# Entrée : `lake/bronze/history/orders_history.jsonl` (50 000 événements JSON, un par ligne).

# %%
import json
from operator import add
from common import get_spark, LAKE, timed, record_timing

spark = get_spark("SaaS-Part2-RDD")
sc = spark.sparkContext
HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"

# %% [markdown]
# ## 1. Charger et parser
# `textFile` est **lazy** : rien n'est lu tant qu'aucune action n'est appelée.
# `minPartitions=8` : sur S3A le fichier (~12 Mo) tiendrait dans 1 seule partition (bloc de 32 Mo)
# -> 8 tâches pour occuper les 4 cœurs.

# %%
lines = sc.textFile(HISTORY, minPartitions=8)
orders = lines.map(json.loads)                       # transformation
print("Partitions :", orders.getNumPartitions())     # getNumPartitions n'est pas une action Spark
print("Nb d'événements :", orders.count())           # ACTION -> premier job
print("Exemple :", orders.first())                   # ACTION

# %% [markdown]
# ## 2. `filter` : uniquement les commandes DELIVERED

# %%
delivered = orders.filter(lambda o: o["status"] == "DELIVERED")
delivered.cache()                                    # réutilisé 3 fois ci-dessous (évite de relire/reparser)
print("Commandes livrées :", delivered.count())

# %% [markdown]
# ## 3. Chiffre d'affaires par ville : `map` + `reduceByKey`

# %%
ca_ville_rdd = (delivered
                .map(lambda o: (o["city"], o["amount_mad"]))
                .reduceByKey(add))

res, t = timed("RDD  CA par ville", lambda: sorted(ca_ville_rdd.collect(), key=lambda kv: -kv[1]))
record_timing("rdd_ca_par_ville", t)
print(f"\n{'Ville':<12}{'CA (MAD)':>14}")
for city, ca in res:
    print(f"{city:<12}{ca:>14,.2f}")

# %% [markdown]
# ## 4. Panier moyen par ville — somme ET nombre en un seul passage
# Deux variantes équivalentes : `aggregateByKey` (accumulateur typé) et `reduceByKey` sur (somme, 1).

# %%
# Variante A : aggregateByKey — zéro = (somme, nb) ; seqOp (dans la partition) ; combOp (entre partitions)
panier_agg = (delivered
              .map(lambda o: (o["city"], o["amount_mad"]))
              .aggregateByKey((0.0, 0),
                              lambda acc, v: (acc[0] + v, acc[1] + 1),
                              lambda a, b: (a[0] + b[0], a[1] + b[1]))
              .mapValues(lambda s: s[0] / s[1]))

# Variante B : reduceByKey sur des couples (montant, 1)
panier_red = (delivered
              .map(lambda o: (o["city"], (o["amount_mad"], 1)))
              .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
              .mapValues(lambda s: s[0] / s[1]))

res_a, _ = timed("RDD  panier moyen (aggregateByKey)", lambda: sorted(panier_agg.collect()), repeat=1)
res_b, _ = timed("RDD  panier moyen (reduceByKey)", lambda: sorted(panier_red.collect()), repeat=1)
assert all(abs(a[1] - b[1]) < 1e-6 for a, b in zip(res_a, res_b)), "les deux variantes doivent coïncider"
print(f"\n{'Ville':<12}{'Panier moyen (MAD)':>20}")
for city, avg in res_a:
    print(f"{city:<12}{avg:>20,.2f}")

# %% [markdown]
# ## 5. Top 5 des restaurants par nombre de commandes livrées

# %%
top5_rdd = (delivered
            .map(lambda o: (o["restaurant_id"], 1))
            .reduceByKey(add))
top5, t = timed("RDD  top 5 restaurants", lambda: top5_rdd.takeOrdered(5, key=lambda kv: -kv[1]))
record_timing("rdd_top5_restaurants", t)
print(f"\n{'Restaurant':<12}{'Livrées':>10}")
for rid, n in top5:
    print(f"{rid:<12}{n:>10}")

# %% [markdown]
# ## 6. Lineage (graphe de dépendances) — `toDebugString()`
# Chaque décalage d'indentation `+-` ou `|` marque une **dépendance large (shuffle)** -> frontière de stage.

# %%
print(ca_ville_rdd.toDebugString().decode("utf-8"))

# %% [markdown]
# | Opération | Type | Pourquoi |
# |---|---|---|
# | `textFile`, `map`, `filter`, `mapValues` | transformation (lazy) | construisent le lineage, ne calculent rien |
# | `reduceByKey`, `aggregateByKey` | transformation (lazy), **dépendance large** | provoque un shuffle |
# | `cache` | lazy (marque seulement) | matérialisé à la 1re action |
# | `count`, `first`, `collect`, `takeOrdered`, `take` | **action** | déclenchent un job |

# %% [markdown]
# ## 7. Bonus qualité : l'historique contient ~2 % de doublons (même `order_id` + `status`)
# Le sujet ne demande pas de dédoublonnage en Partie 2 : les chiffres ci-dessus incluent donc les doublons.
# On mesure ici l'écart ; la Partie 3 écrit la version dédoublonnée (couche Silver).

# %%
dedup = (orders
         .map(lambda o: ((o["order_id"], o["status"]), o))
         .reduceByKey(lambda a, b: a)                 # garde une seule occurrence par clé
         .map(lambda kv: kv[1]))
n_raw, n_dedup = orders.count(), dedup.count()
print(f"Événements bruts : {n_raw} | après dédoublonnage : {n_dedup} | doublons : {n_raw - n_dedup} "
      f"({100 * (n_raw - n_dedup) / n_raw:.2f} %)")

# %% [markdown]
# **Captures à faire maintenant** : Spark UI -> http://localhost:4040 -> onglet *Jobs* (DAG Visualization du job
# `collect` du CA par ville) puis onglet *Stages* (2 stages : map-side puis reduce-side).
# Ne pas arrêter la session avant les captures.
