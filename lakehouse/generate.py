"""Génère les fichiers bruts d'un site e-commerce fictif, comme ils arriveraient chaque jour dans la zone d'atterrissage.

    landing/events/jour=AAAA-MM-JJ/*.json     événements de navigation et d'achat (JSON lignes)
    landing/clients/clients_AAAA-MM-JJ.csv    export quotidien complet du référentiel clients

La génération se fait avec Spark lui-même (spark.range), pour produire des millions de lignes en quelques secondes.
Des défauts réalistes sont injectés à des taux connus, pour vérifier que la couche Silver les attrape :
doublons, identifiants manquants, prix négatifs, types d'événements inconnus, prix « 12,50 » au format français,
deux formats de date, événements en retard et lignes JSON corrompues.
"""
import argparse
import shutil
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.spark import session

CATEGORIES = ["maison", "jardin", "cuisine", "high-tech", "téléphonie", "informatique", "sport", "mode", "beauté", "jouets"]
PAYS = ["FR", "FR", "FR", "BE", "CH", "TN", "MA", "CA"]
N_CLIENTS = 50_000
N_PRODUITS = 500
TAUX = {"doublon": 0.02, "user_null": 0.01, "prix_negatif": 0.005, "type_inconnu": 0.005, "prix_virgule": 0.05,
        "date_fr": 0.03, "retard": 0.01, "json_corrompu": 0.001}


def _pick(liste, col):
    return F.element_at(F.array(*[F.lit(x) for x in liste]), (col % len(liste)).cast("int") + 1)


def generer(racine: Path, jours: int, evenements_par_jour: int, debut: date = date(2026, 11, 1)) -> None:
    spark = session("generation")
    landing = racine / "landing"
    shutil.rmtree(landing, ignore_errors=True)

    for j in range(jours):
        jour = debut + timedelta(days=j)
        r = lambda s: F.rand(seed=1000 * j + s)  # noqa: E731
        df = spark.range(evenements_par_jour).select(
            F.concat(F.lit(f"{jour:%Y%m%d}-"), F.col("id").cast("string")).alias("event_id"),
            F.when(r(1) < TAUX["user_null"], None).otherwise((F.pow(r(2), 2) * N_CLIENTS).cast("int") + 1).alias("user_id"),
            F.concat(F.lit(f"s{jour:%m%d}-"), (F.col("id") / 6).cast("long").cast("string")).alias("session_id"),
            F.when(r(3) < TAUX["type_inconnu"], F.lit("clic??"))
             .when(r(4) < 0.70, "view").when(r(4) < 0.88, "add_to_cart").when(r(4) < 0.97, "purchase")
             .otherwise("remove_from_cart").alias("event_type"),
            ((F.pow(r(5), 1.5) * N_PRODUITS).cast("int") + 1).alias("product_id"),
            (F.unix_timestamp(F.lit(f"{jour} 00:00:00")) + (r(6) * 86_400).cast("int")
             - F.when(r(7) < TAUX["retard"], 86_400).otherwise(0)).alias("epoch"),
            F.when(r(8) < TAUX["prix_negatif"], -1).otherwise(1).alias("signe"),
            (F.floor(r(9) * 3) + 1).cast("int").alias("quantity"),
            _pick(PAYS, F.floor(r(10) * 1000)).alias("country"),
            _pick(["mobile", "mobile", "desktop", "tablette"], F.floor(r(11) * 1000)).alias("device"),
            r(12).alias("u_prix"), r(13).alias("u_date"),
        )
        df = (df
              .withColumn("category", _pick(CATEGORIES, F.col("product_id")))
              .withColumn("prix", F.round(F.col("signe") * (5 + (F.col("product_id") * 7919 % 600) * 0.83), 2))
              .withColumn("price", F.when(F.col("u_prix") < TAUX["prix_virgule"],
                                          F.regexp_replace(F.format_number("prix", 2), "\\.", ","))
                          .otherwise(F.col("prix").cast("string")))
              .withColumn("ts", F.when(F.col("u_date") < TAUX["date_fr"],
                                       F.date_format(F.from_unixtime("epoch"), "dd/MM/yyyy HH:mm:ss"))
                          .otherwise(F.date_format(F.from_unixtime("epoch"), "yyyy-MM-dd'T'HH:mm:ss'Z'")))
              .drop("epoch", "signe", "prix", "u_prix", "u_date"))
        doublons = df.sample(fraction=TAUX["doublon"], seed=j)
        sortie = landing / "events" / f"jour={jour}"
        df.unionByName(doublons).repartition(4).write.mode("overwrite").json(str(sortie))
        corrompues = int(evenements_par_jour * TAUX["json_corrompu"])
        (sortie / "part-corrompu.json").write_text(
            "".join(f'{{"event_id": "{jour:%Y%m%d}-x{i}", "user_id": 12, "event_type": "view", "pri\n'
                    for i in range(corrompues)), encoding="utf-8")

        # Référentiel clients : chaque jour, quelques % des clients changent de ville ou de segment (alimente le SCD2).
        clients = spark.range(1, N_CLIENTS + 1).select(
            F.col("id").alias("user_id"),
            F.concat(F.lit("client "), F.col("id")).alias("nom"),
            _pick(["Paris", "Lyon", "Lille", "Marseille", "Tunis", "Bruxelles", "Genève", "Montréal"],
                  F.col("id") + F.when(F.rand(seed=50 + j) < 0.01 * j, j).otherwise(0)).alias("ville"),
            _pick(["standard", "premium", "pro"], (F.col("id") * 31 % 7) + F.when(F.rand(seed=90 + j) < 0.005 * j, 1)
                  .otherwise(0)).alias("segment"))
        (clients.coalesce(1).write.mode("overwrite").option("header", True)
         .csv(str(landing / "clients" / f"clients_{jour}")))
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--racine", default="lake")
    ap.add_argument("--jours", type=int, default=7)
    ap.add_argument("--evenements-par-jour", type=int, default=300_000)
    a = ap.parse_args()
    generer(Path(a.racine), a.jours, a.evenements_par_jour)
