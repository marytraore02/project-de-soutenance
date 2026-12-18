"""Paramètres communs du moteur REES46 : chemins, schéma du CSV, constantes.

Les seuils des règles de détection seront ajoutés ici au fur et à mesure.
"""
from pathlib import Path

PYTHON_DIR = Path(__file__).resolve().parents[1]      # dossier python/ du dépôt
PROCESSED_DIR = PYTHON_DIR / "data" / "processed"     # Parquet typés (ignoré par git)

# Schéma vérifié par l'audit (octobre et novembre 2019) : 9 colonnes
CSV_COLUMNS = [
    "event_time", "event_type", "product_id", "category_id",
    "category_code", "brand", "price", "user_id", "user_session",
]
DATE_FORMAT = "%Y-%m-%d %H:%M:%S UTC"

# remove_from_cart est documenté dans la source mais absent d'octobre et novembre 2019
EVENT_TYPES = ["view", "cart", "remove_from_cart", "purchase"]

# Ordre de départage de deux événements de la même seconde (convention documentée,
# pas un ordre causal prouvé : les événements concernés sont signalés par ambiguous_order)
EVENT_TYPE_RANK = {"view": 0, "cart": 1, "remove_from_cart": 2, "purchase": 3}

CHUNK_ROWS = 1_000_000
