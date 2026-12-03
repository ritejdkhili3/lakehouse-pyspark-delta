"""Exécute toute la chaîne et mesure ce qui se passe.

    python -m lakehouse.pipeline --jours 7 --evenements-par-jour 300000

Étapes : génération → Bronze (flux) → Silver (flux + MERGE) → dimension clients SCD2 → Gold → maintenance.
Puis vérifications : relance à vide (idempotence) et compactage OPTIMIZE ZORDER.
Résultats : reports/metrics.json et reports/RESULTATS.md
"""
import argparse
import json
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse import bronze, gold, silver
from lakehouse.generate import TAUX, generer
from lakehouse.spark import session

ROOT = Path(__file__).resolve().parent.parent


def chrono(etapes: dict, nom: str, fn, *args):
    t = time.perf_counter()
    res = fn(*args)
    etapes[nom] = round(time.perf_counter() - t, 1)
    return res


def nb_fichiers(spark, chemin: str) -> int:
    return spark.sql(f"DESCRIBE DETAIL delta.`{chemin}`").first()["numFiles"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--racine", default=str(ROOT / "lake"))
    ap.add_argument("--jours", type=int, default=7)
    ap.add_argument("--evenements-par-jour", type=int, default=300_000)
    ap.add_argument("--sans-generation", action="store_true")
    a = ap.parse_args()
    racine = Path(a.racine)
    etapes: dict[str, float] = {}

    if not a.sans_generation:
        chrono(etapes, "génération", generer, racine, a.jours, a.evenements_par_jour)
    spark = session("lakehouse")

    lignes_bronze = chrono(etapes, "bronze (flux)", bronze.ingerer_evenements, spark, racine)
    chrono(etapes, "silver événements (flux + MERGE)", silver.evenements, spark, racine)
    chrono(etapes, "silver clients (SCD2)", silver.clients_scd2, spark, racine)
    tailles_gold = chrono(etapes, "gold", gold.construire, spark, racine)

    s_path = str(racine / "silver" / "events")
    ev = spark.read.format("delta").load(s_path)
    quar = spark.read.format("delta").load(str(racine / "silver" / "quarantaine"))
    n_silver, n_quar = ev.count(), quar.count()
    raisons = {r["regle"]: r["n"] for r in quar.select(F.explode("regles_violees").alias("regle"))
               .groupBy("regle").agg(F.count("*").alias("n")).collect()}
    dim = spark.read.format("delta").load(str(racine / "silver" / "dim_clients"))
    n_versions, n_clients = dim.count(), dim.filter("est_courant").count()

    # Idempotence : relancer la chaîne sans nouveau fichier ne doit rien ajouter.
    relance = bronze.ingerer_evenements(spark, racine)
    silver.evenements(spark, racine)
    n_silver_apres = spark.read.format("delta").load(s_path).count()

    # Maintenance : compactage des petits fichiers et tri Z-order sur user_id (saut de fichiers à la lecture).
    requete = lambda: spark.read.format("delta").load(s_path).filter("user_id = 4242").count()  # noqa: E731
    requete()
    t = time.perf_counter(); requete(); avant_ms = (time.perf_counter() - t) * 1000  # noqa: E702
    fichiers_avant = nb_fichiers(spark, s_path)
    chrono(etapes, "OPTIMIZE ZORDER BY user_id", lambda: DeltaTable.forPath(spark, s_path).optimize().executeZOrderBy("user_id"))
    fichiers_apres = nb_fichiers(spark, s_path)
    requete()
    t = time.perf_counter(); requete(); apres_ms = (time.perf_counter() - t) * 1000  # noqa: E702

    m = {
        "volume": {"jours": a.jours, "evenements_par_jour": a.evenements_par_jour,
                   "lignes_bronze": lignes_bronze, "lignes_silver": n_silver, "lignes_quarantaine": n_quar,
                   "doublons_ecartes": lignes_bronze - n_silver - n_quar},
        "quarantaine_par_regle": raisons,
        "taux_injectes": TAUX,
        "scd2": {"clients": n_clients, "versions_totales": n_versions, "changements_historises": n_versions - n_clients},
        "gold": tailles_gold,
        "idempotence": {"lignes_ingerees_a_la_relance": relance, "silver_avant": n_silver, "silver_apres": n_silver_apres},
        "optimize": {"fichiers_avant": fichiers_avant, "fichiers_apres": fichiers_apres,
                     "requete_un_client_ms_avant": round(avant_ms), "requete_un_client_ms_apres": round(apres_ms)},
        "durees_s": etapes,
    }
    (ROOT / "reports").mkdir(exist_ok=True)
    (ROOT / "reports" / "metrics.json").write_text(json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
    (ROOT / "reports" / "RESULTATS.md").write_text(rapport(m), encoding="utf-8")
    print(rapport(m))
    spark.stop()


def _n(x: int) -> str:
    return f"{x:,}".replace(",", "\u202f")


def rapport(m: dict) -> str:
    v, o = m["volume"], m["optimize"]
    l = ["# Résultats de la dernière exécution", "",
         f"**{_n(v['lignes_bronze'])} lignes brutes** ({v['jours']} jours × {_n(v['evenements_par_jour'])} événements "
         "+ doublons + lignes corrompues).", "",
         "| Couche | Lignes |", "|---|---|",
         f"| Bronze (brut) | {_n(v['lignes_bronze'])} |", f"| Silver (propre) | {_n(v['lignes_silver'])} |",
         f"| Quarantaine | {_n(v['lignes_quarantaine'])} |", f"| Doublons écartés par le MERGE | {_n(v['doublons_ecartes'])} |",
         "", "## Quarantaine par règle", "", "| Règle | Lignes |", "|---|---|"]
    l += [f"| {k} | {_n(n)} |" for k, n in sorted(m["quarantaine_par_regle"].items(), key=lambda x: -x[1])]
    s, i = m["scd2"], m["idempotence"]
    l += ["", "## Contrôles", "",
          f"- **SCD2** : {_n(s['clients'])} clients, {_n(s['changements_historises'])} changements historisés.",
          f"- **Idempotence** : relance sans nouveau fichier → {i['lignes_ingerees_a_la_relance']} ligne ingérée, "
          f"Silver {_n(i['silver_avant'])} → {_n(i['silver_apres'])} lignes.",
          f"- **OPTIMIZE ZORDER** : {o['fichiers_avant']} → {o['fichiers_apres']} fichiers ; requête sur un client "
          f"{o['requete_un_client_ms_avant']} ms → {o['requete_un_client_ms_apres']} ms.",
          "", "## Tables Gold", "", "| Table | Lignes |", "|---|---|"]
    l += [f"| {k} | {_n(n)} |" for k, n in m["gold"].items()]
    l += ["", "## Durées (s)", "", "| Étape | Secondes |", "|---|---|"]
    l += [f"| {k} | {d} |" for k, d in m["durees_s"].items()]
    return "\n".join(l) + "\n"


if __name__ == "__main__":
    main()
