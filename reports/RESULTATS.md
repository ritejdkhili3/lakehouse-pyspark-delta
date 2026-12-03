# Résultats de la dernière exécution

**2 143 837 lignes brutes** (7 jours × 300 000 événements + doublons + lignes corrompues).

| Couche | Lignes |
|---|---|
| Bronze (brut) | 2 143 837 |
| Silver (propre) | 2 057 988 |
| Quarantaine | 44 980 |
| Doublons écartés par le MERGE | 40 869 |

## Quarantaine par règle

| Règle | Lignes |
|---|---|
| client_renseigne | 23 714 |
| type_connu | 12 944 |
| prix_positif | 12 784 |
| quantite_plausible | 2 100 |
| date_lisible | 2 100 |
| json_valide | 2 100 |

## Contrôles

- **SCD2** : 50 000 clients, 26 312 changements historisés.
- **Idempotence** : relance sans nouveau fichier → 0 ligne ingérée, Silver 2 057 988 → 2 057 988 lignes.
- **OPTIMIZE ZORDER** : 64 → 8 fichiers ; requête sur un client 453 ms → 398 ms.

## Tables Gold

| Table | Lignes |
|---|---|
| ventes_jour | 80 |
| entonnoir_jour | 8 |
| segments_rfm | 33 673 |
| ca_segment_client | 24 |

## Durées (s)

| Étape | Secondes |
|---|---|
| génération | 23.2 |
| bronze (flux) | 24.2 |
| silver événements (flux + MERGE) | 96.6 |
| silver clients (SCD2) | 34.7 |
| gold | 16.1 |
| OPTIMIZE ZORDER BY user_id | 19.3 |
