"""Règles de qualité de la couche Silver, écrites une fois et appliquées à chaque ligne.

Une ligne qui échoue à au moins une règle part en quarantaine avec la liste des règles violées,
au lieu d'être supprimée en silence : l'équipe source peut corriger, et on mesure la qualité dans le temps.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

TYPES_EVENEMENTS = ["view", "add_to_cart", "remove_from_cart", "purchase"]


def regles() -> dict[str, Column]:
    return {
        "json_valide": F.col("event_id").isNotNull(),
        "client_renseigne": F.col("user_id").isNotNull(),
        "type_connu": F.col("event_type").isin(TYPES_EVENEMENTS),
        "prix_positif": F.col("price").isNotNull() & (F.col("price") > 0),
        "date_lisible": F.col("event_ts").isNotNull(),
        "quantite_plausible": F.col("quantity").between(1, 100),
    }


def violations() -> Column:
    """Tableau des noms de règles violées par la ligne (vide si la ligne est bonne)."""
    return F.filter(F.array(*[F.when(~F.coalesce(cond, F.lit(False)), F.lit(nom)) for nom, cond in regles().items()]),
                    lambda x: x.isNotNull())
