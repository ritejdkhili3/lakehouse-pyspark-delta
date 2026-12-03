"""Couche Gold : tables prêtes pour les tableaux de bord (Power BI, Tableau) et les data scientists.

- ventes_jour        CA, commandes, panier moyen, acheteurs par jour et catégorie
- entonnoir_jour     sessions vue → panier → achat, avec taux de conversion
- segments_rfm       segmentation Récence / Fréquence / Montant des clients acheteurs
- ca_segment_client  CA par segment et ville, via la version COURANTE de la dimension clients (SCD2)
"""
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def construire(spark: SparkSession, racine: Path) -> dict[str, int]:
    ev = spark.read.format("delta").load(str(racine / "silver" / "events"))
    achats = ev.filter(F.col("event_type") == "purchase").withColumn("montant", F.col("price") * F.col("quantity"))
    gold = racine / "gold"

    ventes = (achats.groupBy("event_date", "category")
              .agg(F.round(F.sum("montant"), 2).alias("ca"), F.count("*").alias("commandes"),
                   F.countDistinct("user_id").alias("acheteurs"))
              .withColumn("panier_moyen", F.round(F.col("ca") / F.col("commandes"), 2)))

    sessions = (ev.groupBy("event_date", "session_id")
                .agg(*[F.max((F.col("event_type") == t).cast("int")).alias(t) for t in ["view", "add_to_cart", "purchase"]]))
    entonnoir = (sessions.groupBy("event_date")
                 .agg(F.count("*").alias("sessions"), F.sum("view").alias("avec_vue"),
                      F.sum("add_to_cart").alias("avec_panier"), F.sum("purchase").alias("avec_achat"))
                 .withColumn("taux_panier", F.round(F.col("avec_panier") / F.col("sessions"), 4))
                 .withColumn("taux_conversion", F.round(F.col("avec_achat") / F.col("sessions"), 4)))

    fin = achats.agg(F.max("event_date")).first()[0]
    rfm = (achats.groupBy("user_id")
           .agg(F.datediff(F.lit(fin), F.max("event_date")).alias("recence_jours"),
                F.count("*").alias("frequence"), F.round(F.sum("montant"), 2).alias("montant")))
    for col, asc in [("recence_jours", False), ("frequence", True), ("montant", True)]:
        ordre = F.col(col).asc() if asc else F.col(col).desc()
        rfm = rfm.withColumn(f"note_{col.split('_')[0]}", F.ntile(5).over(Window.orderBy(ordre)))
    rfm = rfm.withColumn("segment_rfm", F.when((F.col("note_recence") >= 4) & (F.col("note_frequence") >= 4), "champions")
                         .when(F.col("note_recence") >= 4, "récents")
                         .when(F.col("note_frequence") >= 4, "fidèles à relancer")
                         .when(F.col("note_recence") <= 2, "en sommeil").otherwise("à développer"))

    clients = (spark.read.format("delta").load(str(racine / "silver" / "dim_clients"))
               .filter("est_courant").select("user_id", "segment", "ville"))
    # La dimension tient en mémoire : jointure « broadcast », sans shuffle de la grosse table de faits.
    ca_segment = (achats.join(F.broadcast(clients), "user_id")
                  .groupBy("segment", "ville").agg(F.round(F.sum("montant"), 2).alias("ca"),
                                                   F.countDistinct("user_id").alias("clients")))

    tailles = {}
    for nom, df, part in [("ventes_jour", ventes, "event_date"), ("entonnoir_jour", entonnoir, None),
                          ("segments_rfm", rfm, None), ("ca_segment_client", ca_segment, None)]:
        w = df.write.format("delta").mode("overwrite").option("overwriteSchema", True)
        (w.partitionBy(part) if part else w).save(str(gold / nom))
        tailles[nom] = spark.read.format("delta").load(str(gold / nom)).count()
    return tailles
