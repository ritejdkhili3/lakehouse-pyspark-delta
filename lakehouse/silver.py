"""Couche Silver : données propres, typées, dédoublonnées ; clients historisés (SCD de type 2).

Événements : lecture en flux de la Bronze, puis pour chaque micro-lot (foreachBatch) :
  1. parsing JSON avec un schéma explicite (les lignes corrompues donnent des champs nuls) ;
  2. normalisation : deux formats de date, prix « 12,50 » ou « 12.50 » ;
  3. contrôle qualité : les lignes en erreur vont en quarantaine avec la raison ;
  4. MERGE sur event_id : un doublon, un événement en retard ou un lot rejoué ne crée jamais de double comptage.
"""
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from lakehouse.quality import violations

SCHEMA_EVENEMENT = StructType([
    StructField("event_id", StringType()), StructField("user_id", IntegerType()),
    StructField("session_id", StringType()), StructField("event_type", StringType()),
    StructField("product_id", IntegerType()), StructField("category", StringType()),
    StructField("price", StringType()), StructField("quantity", IntegerType()),
    StructField("country", StringType()), StructField("device", StringType()), StructField("ts", StringType()),
])


def normaliser(bronze: DataFrame) -> DataFrame:
    e = F.from_json("ligne_brute", SCHEMA_EVENEMENT)
    return (bronze.select(e.alias("e"), "fichier_source", "ingere_le").select("e.*", "fichier_source", "ingere_le")
            .withColumn("event_ts", F.coalesce(F.try_to_timestamp("ts", F.lit("yyyy-MM-dd'T'HH:mm:ss'Z'")),
                                               F.try_to_timestamp("ts", F.lit("dd/MM/yyyy HH:mm:ss"))))
            .withColumn("price", F.regexp_replace("price", ",", ".").try_cast("decimal(10,2)"))
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("regles_violees", violations()))


def _traiter_lot(spark: SparkSession, racine: Path):
    cible = str(racine / "silver" / "events")
    quarantaine = str(racine / "silver" / "quarantaine")

    def traiter(lot: DataFrame, lot_id: int) -> None:
        df = normaliser(lot)
        (df.filter(F.size("regles_violees") > 0)
         .select("event_id", "regles_violees", "fichier_source", "ingere_le", F.lit(lot_id).alias("lot"))
         .write.format("delta").mode("append").save(quarantaine))
        bons = (df.filter(F.size("regles_violees") == 0)
                .drop("regles_violees", "ts")
                .dropDuplicates(["event_id"]))
        if not DeltaTable.isDeltaTable(spark, cible):
            bons.write.format("delta").partitionBy("event_date").save(cible)
            return
        (DeltaTable.forPath(spark, cible).alias("s")
         .merge(bons.alias("n"), "s.event_id = n.event_id AND s.event_date = n.event_date")
         .whenNotMatchedInsertAll()
         .execute())

    return traiter


def evenements(spark: SparkSession, racine: Path) -> None:
    requete = (spark.readStream.format("delta").option("maxFilesPerTrigger", 20)
               .load(str(racine / "bronze" / "events"))
               .writeStream.foreachBatch(_traiter_lot(spark, racine))
               .option("checkpointLocation", str(racine / "_checkpoints" / "silver_events"))
               .trigger(availableNow=True).start())
    requete.awaitTermination()


def clients_scd2(spark: SparkSession, racine: Path) -> int:
    """Historise le référentiel clients : une nouvelle version à chaque changement de ville ou de segment.

    Chaque export quotidien est appliqué dans l'ordre avec un MERGE en deux temps (motif classique du SCD2) :
    la version courante modifiée est clôturée (valide_jusqu_au, est_courant = false) et la nouvelle insérée.
    """
    cible = str(racine / "silver" / "dim_clients")
    exports = sorted((racine / "landing" / "clients").glob("clients_*"))
    deja = set()
    if DeltaTable.isDeltaTable(spark, cible):
        deja = {r[0] for r in spark.read.format("delta").load(cible).select("source").distinct().collect()}
    appliques = 0
    for export in exports:
        if export.name in deja:
            continue
        jour = export.name.removeprefix("clients_")
        snap = (spark.read.option("header", True).csv(str(export))
                .select(F.col("user_id").cast("int"), "nom", "ville", "segment")
                .withColumn("empreinte", F.sha2(F.concat_ws("|", "ville", "segment"), 256)))
        nouvelles = (snap.withColumn("valide_du", F.lit(jour).cast("date"))
                     .withColumn("valide_jusqu_au", F.lit(None).cast("date"))
                     .withColumn("est_courant", F.lit(True)).withColumn("source", F.lit(export.name)))
        if not DeltaTable.isDeltaTable(spark, cible):
            nouvelles.write.format("delta").save(cible)
            appliques += 1
            continue
        dim = DeltaTable.forPath(spark, cible)
        courantes = dim.toDF().filter("est_courant")
        changees = (snap.alias("n").join(courantes.alias("c"), "user_id")
                    .filter(F.col("n.empreinte") != F.col("c.empreinte")).select("n.*"))
        # Lignes à insérer avec une clé nulle (forcent l'INSERT) + toutes les lignes avec leur clé (UPDATE / INSERT).
        a_merger = (changees.withColumn("cle", F.lit(None).cast("int"))
                    .unionByName(snap.withColumn("cle", F.col("user_id"))))
        (dim.alias("d").merge(a_merger.alias("m"), "d.user_id = m.cle AND d.est_courant")
         .whenMatchedUpdate(condition="d.empreinte <> m.empreinte",
                            set={"est_courant": "false", "valide_jusqu_au": F.date_sub(F.lit(jour).cast("date"), 1)})
         .whenNotMatchedInsert(values={
             "user_id": "m.user_id", "nom": "m.nom", "ville": "m.ville", "segment": "m.segment",
             "empreinte": "m.empreinte", "valide_du": F.lit(jour).cast("date"), "valide_jusqu_au": "null",
             "est_courant": "true", "source": F.lit(export.name)})
         .execute())
        appliques += 1
    return appliques
