"""Couche Bronze : ingestion incrémentale des fichiers bruts, sans rien perdre.

Spark Structured Streaming avec `trigger(availableNow=True)` : à chaque exécution, seuls les NOUVEAUX fichiers
sont lus (le checkpoint mémorise ce qui a déjà été ingéré). Relancer le job ne crée donc aucun doublon,
et le même code passe en temps réel en changeant simplement le trigger.
On stocke la ligne brute telle quelle (même corrompue) : la Bronze sert de preuve et permet de tout rejouer.
"""
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def ingerer_evenements(spark: SparkSession, racine: Path) -> int:
    source = racine / "landing" / "events"
    cible = racine / "bronze" / "events"
    flux = (spark.readStream.format("text")
            .option("maxFilesPerTrigger", 5)  # environ un jour de fichiers par micro-lot
            .option("pathGlobFilter", "*.json")
            .load(str(source))
            .select(F.col("value").alias("ligne_brute"),
                    F.col("_metadata.file_path").alias("fichier_source"),
                    F.current_timestamp().alias("ingere_le"),
                    F.col("jour").cast("string").alias("jour_fichier")))
    requete = (flux.writeStream.format("delta")
               .option("checkpointLocation", str(racine / "_checkpoints" / "bronze_events"))
               .partitionBy("jour_fichier")
               .trigger(availableNow=True)
               .start(str(cible)))
    requete.awaitTermination()
    progres = [p for p in requete.recentProgress if p]
    return sum(int(p["numInputRows"]) for p in progres)
