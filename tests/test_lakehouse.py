"""Tests sur une petite session Spark locale (quelques secondes, sans cluster)."""
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from lakehouse import bronze, gold, silver
from lakehouse.generate import generer
from lakehouse.spark import session


@pytest.fixture(scope="module")
def spark():
    s = session("tests", partitions=4)
    yield s
    s.stop()


def test_normalisation_et_qualite(spark):
    lignes = [
        '{"event_id":"a","user_id":1,"event_type":"purchase","price":"12,50","quantity":2,"ts":"01/11/2026 10:00:00"}',
        '{"event_id":"b","user_id":1,"event_type":"view","price":"9.90","quantity":1,"ts":"2026-11-01T10:00:00Z"}',
        '{"event_id":"c","user_id":null,"event_type":"clic??","price":"-3","quantity":1,"ts":"2026-11-01T10:00:00Z"}',
        '{"event_id":"d","user_id":2,"event_type":"vi',
    ]
    df = spark.createDataFrame([(l, "f", None) for l in lignes], "ligne_brute string, fichier_source string, ingere_le timestamp")
    r = {row["event_id"]: row for row in silver.normaliser(df).collect()}
    assert float(r["a"]["price"]) == 12.5
    assert r["a"]["event_ts"] == r["b"]["event_ts"]  # les deux formats de date donnent le même instant
    assert r["a"]["regles_violees"] == [] and r["b"]["regles_violees"] == []
    assert set(r["c"]["regles_violees"]) == {"client_renseigne", "type_connu", "prix_positif"}
    assert "json_valide" in r[None]["regles_violees"]  # la ligne corrompue n'a plus d'event_id


def test_chaine_complete_idempotente(spark, tmp_path: Path):
    generer(tmp_path, jours=2, evenements_par_jour=3000)
    spark = session("tests", partitions=4)  # generer() arrête sa propre session
    n_bronze = bronze.ingerer_evenements(spark, tmp_path)
    silver.evenements(spark, tmp_path)
    ev = spark.read.format("delta").load(str(tmp_path / "silver" / "events"))
    quar = spark.read.format("delta").load(str(tmp_path / "silver" / "quarantaine"))
    n_silver, n_quar = ev.count(), quar.count()

    assert ev.select("event_id").distinct().count() == n_silver  # aucun doublon
    assert n_bronze > n_silver + n_quar  # les doublons ont été écartés
    assert bronze.ingerer_evenements(spark, tmp_path) == 0  # relance : rien de nouveau
    silver.evenements(spark, tmp_path)
    assert spark.read.format("delta").load(str(tmp_path / "silver" / "events")).count() == n_silver

    assert silver.clients_scd2(spark, tmp_path) == 2
    assert silver.clients_scd2(spark, tmp_path) == 0  # export déjà appliqué
    dim = spark.read.format("delta").load(str(tmp_path / "silver" / "dim_clients"))
    assert dim.filter("est_courant").count() == dim.select("user_id").distinct().count()  # 1 version courante / client
    fermees = dim.filter("NOT est_courant")
    assert fermees.count() > 0 and fermees.filter(F.col("valide_jusqu_au").isNull()).count() == 0

    tailles = gold.construire(spark, tmp_path)
    assert all(n > 0 for n in tailles.values())
    entonnoir = spark.read.format("delta").load(str(tmp_path / "gold" / "entonnoir_jour"))
    assert entonnoir.filter("avec_achat > sessions OR avec_panier > sessions").count() == 0
