# 🏞️ Lakehouse e-commerce avec PySpark et Delta Lake

Une chaîne de données Big Data complète, de l'arrivée des fichiers bruts jusqu'aux tables prêtes pour Power BI, construite selon l'**architecture médaillon** (Bronze → Silver → Gold) avec **Apache Spark 4** et **Delta Lake**.

Les données sont celles d'un site e-commerce fictif : **2,1 millions d'événements** sur 7 jours (vues, paniers, achats) et un référentiel de 50 000 clients, avec les défauts qu'on rencontre en vrai : doublons, champs manquants, formats de date et de prix différents, lignes JSON corrompues, événements arrivés en retard.

**Stack :** PySpark 4 · Delta Lake 4 · Spark Structured Streaming · Airflow · pytest · GitHub Actions

## Architecture

```mermaid
flowchart LR
    L[Zone d'atterrissage<br/>JSON + CSV quotidiens] -->|Structured Streaming<br/>availableNow + checkpoint| B[(Bronze<br/>lignes brutes)]
    B -->|foreachBatch :<br/>parsing, qualité, MERGE| S[(Silver<br/>événements propres)]
    B -->|règles violées| Q[(Quarantaine)]
    L -->|MERGE SCD2| D[(Silver<br/>dim_clients historisée)]
    S --> G1[(Gold : ventes_jour)]
    S --> G2[(Gold : entonnoir_jour)]
    S --> G3[(Gold : segments_rfm)]
    S & D -->|jointure broadcast| G4[(Gold : ca_segment_client)]
```

| Couche | Ce qu'elle fait | Techniques |
|---|---|---|
| **Bronze** | Ingère uniquement les nouveaux fichiers et garde chaque ligne telle quelle, même corrompue | Structured Streaming, `trigger(availableNow)`, checkpoint (exactement une fois), partitionnement |
| **Silver** | Parse, normalise (2 formats de date, prix « 12,50 » ou « 12.50 »), applique 6 règles de qualité, isole les lignes en erreur, dédoublonne | `from_json` avec schéma explicite, `try_cast`, quarantaine avec motif, `MERGE` sur `event_id` |
| **Silver clients** | Historise chaque changement de ville ou de segment | **SCD de type 2** avec `MERGE` Delta (clôture de l'ancienne version + insertion de la nouvelle) |
| **Gold** | Tables métier : CA par jour et catégorie, entonnoir de conversion, segmentation RFM, CA par segment client | agrégations, fonctions de fenêtre (`ntile`), jointure `broadcast` |
| **Maintenance** | Compacte les petits fichiers et trie les données pour lire moins | `OPTIMIZE … ZORDER BY user_id` |

## Résultats (exécution locale, 2 cœurs, 2,1 M de lignes)

| Couche | Lignes |
|---|---|
| Bronze (brut) | 2 143 837 |
| Silver (propre) | 2 057 988 |
| Quarantaine | 44 980 |
| Doublons écartés par le MERGE | 40 869 |

Chaque défaut injecté par le générateur est retrouvé dans la quarantaine au bon taux. Par exemple, 1 % d'événements sans client donne 23 714 lignes sur la règle `client_renseigne`, et les 2 100 lignes JSON corrompues sont toutes isolées.

| Contrôle | Résultat |
|---|---|
| **Idempotence** : relance de toute la chaîne sans nouveau fichier | 0 ligne ingérée, Silver inchangée (2 057 988 lignes) |
| **SCD2** | 50 000 clients, 26 312 changements historisés, une seule version courante par client |
| **OPTIMIZE ZORDER** | 64 → 8 fichiers dans la table Silver |
| **Durée totale** | environ 3 min 30 s, de la génération jusqu'au Gold |

Le détail complet est dans [`reports/RESULTATS.md`](reports/RESULTATS.md). La CI rejoue la chaîne à chaque push (7 jours × 100 000 événements) et publie le rapport.

## Utilisation

```bash
# Prérequis : Java 17 ou 21
pip install -r requirements.txt

python -m lakehouse.pipeline --jours 7 --evenements-par-jour 300000   # toute la chaîne + rapport
pytest -q                                                              # tests sur une session Spark locale
```

Les tables Delta sont écrites dans `lake/` et se lisent depuis Spark, depuis Power BI (connecteur Delta / Parquet) ou depuis DuckDB.

## Structure

```
lakehouse/
  generate.py   # génération des fichiers bruts avec défauts injectés (avec Spark, pour la volumétrie)
  bronze.py     # ingestion incrémentale en flux
  quality.py    # règles de qualité
  silver.py     # normalisation, quarantaine, MERGE, SCD2 clients
  gold.py       # tables métier
  pipeline.py   # orchestration locale, contrôles et rapport
  spark.py      # session Spark + Delta (seul fichier à changer pour un cluster)
dags/lakehouse_dag.py   # orchestration quotidienne Airflow
tests/                  # normalisation, qualité, idempotence, SCD2, cohérence du Gold
```

## Passage à l'échelle

Le code tourne tel quel sur un cluster (Databricks, EMR, Dataproc). Seule la session Spark change. Pour passer de l'ingestion quotidienne au temps réel, il suffit de remplacer `trigger(availableNow=True)` par `trigger(processingTime="1 minute")` et la zone d'atterrissage par un topic Kafka.
