"""Schéma des événements : source unique de vérité (générateur, validateurs, dictionnaire de données).

Chaque ligne JSONL = un objet plat (champs communs A/B) + un objet `properties`
(propriétés spécifiques à l'événement). Les montants sont des entiers en XOF.
"""
from __future__ import annotations

from collections import namedtuple

SCHEMA_VERSION = "1.0.0"
CURRENCY = "XOF"

STEPS = ["arrival", "search", "results", "product", "cart", "checkout", "payment", "confirmation"]
STEP_RANK = {s: i for i, s in enumerate(STEPS)}

Field = namedtuple("Field", "name dtype nullable group description allowed")

PLATFORMS = ["web", "android", "ios"]
DEVICE_TYPES = ["mobile", "desktop", "tablet"]
OS_NAMES = ["Android", "iOS", "iPadOS", "Windows", "macOS", "Linux"]
CONNECTION_TYPES = ["wifi", "4g", "3g"]

FIELDS = [
    # ---- A. Identifiants et informations générales
    Field("event_id", "string", False, "A. Identifiants",
          "Identifiant unique de l'événement (UUID v4). Un doublon d'envoi (retry) conserve le MÊME event_id.", None),
    Field("event_name", "string", False, "A. Identifiants", "Nom de l'événement (voir section Événements).", None),
    Field("event_timestamp", "timestamp", False, "A. Identifiants",
          "Instant de l'action côté client, UTC, précision milliseconde (ISO 8601 `...Z`).", None),
    Field("collector_timestamp", "timestamp", False, "A. Identifiants",
          "Instant de réception par le collecteur, UTC, ms. Toujours >= event_timestamp ; peut être très postérieur (retards).", None),
    Field("distinct_id", "string", False, "A. Identifiants",
          "Identifiant pseudonymisé de l'utilisateur (stable entre ses sessions). Si consent_analytics=false : pseudonyme propre à la session (`anon_...`).", None),
    Field("user_id", "string", True, "A. Identifiants",
          "Identifiant de compte pseudonymisé, présent uniquement quand l'utilisateur est identifié (connecté). Null avant identification et pour les anonymes.", None),
    Field("device_id", "string", False, "A. Identifiants", "Identifiant pseudonymisé du terminal (`tmp_...` propre à la session sans consentement).", None),
    Field("session_id", "string", False, "A. Identifiants", "Identifiant de session (opaque, n'encode aucune information de scénario).", None),
    Field("session_index", "int", False, "A. Identifiants", "Numéro d'ordre (1, 2, ...) de la session pour cet utilisateur.", None),
    Field("event_index", "int", False, "A. Identifiants", "Position de l'événement dans la session (0, 1, ...), dans l'ordre de PRODUCTION.", None),
    # ---- B. Contexte technique
    Field("platform", "string", False, "B. Contexte technique", "Plateforme.", PLATFORMS),
    Field("device_type", "string", False, "B. Contexte technique", "Type de terminal.", DEVICE_TYPES),
    Field("os_name", "string", False, "B. Contexte technique", "Système d'exploitation.", OS_NAMES),
    Field("os_version", "string", False, "B. Contexte technique", "Version du système.", None),
    Field("browser_name", "string", True, "B. Contexte technique", "Navigateur (null pour les applications Android/iOS).", None),
    Field("browser_version", "string", True, "B. Contexte technique", "Version majeure du navigateur.", None),
    Field("app_version", "string", True, "B. Contexte technique", "Version de l'application mobile (null sur le web).", None),
    Field("screen_width", "int", False, "B. Contexte technique", "Largeur d'écran en pixels CSS.", None),
    Field("screen_height", "int", False, "B. Contexte technique", "Hauteur d'écran en pixels CSS.", None),
    Field("connection_type", "string", False, "B. Contexte technique", "Type de connexion réseau de la session.", CONNECTION_TYPES),
    Field("language", "string", False, "B. Contexte technique", "Langue du navigateur/appareil (ex. fr-SN).", None),
    Field("timezone", "string", False, "B. Contexte technique", "Fuseau IANA (ex. Africa/Dakar).", None),
    Field("geo_country", "string", False, "B. Contexte technique", "Pays (ISO 3166-1 alpha-2), niveau général.", None),
    Field("geo_city", "string", False, "B. Contexte technique", "Ville, niveau général (aucune localisation précise).", None),
    Field("page_url", "string", False, "B. Contexte technique",
          "URL de la page/écran courant (domaine fictif `.example` ; `app://boutique-demo/...` pour les applications).", None),
    Field("page_path", "string", False, "B. Contexte technique", "Chemin de la page courante, sans paramètres de requête.", None),
    Field("referrer", "string", True, "B. Contexte technique",
          "Référent : source externe sur la page d'arrivée, page précédente ensuite (web). Null pour les applications ou l'accès direct.", None),
    Field("utm_source", "string", True, "B. Contexte technique", "Source de campagne (constante sur la session).", None),
    Field("utm_medium", "string", True, "B. Contexte technique", "Médium de campagne.", None),
    Field("utm_campaign", "string", True, "B. Contexte technique", "Nom de campagne (fictif).", None),
    Field("consent_analytics", "bool", False, "B. Contexte technique", "Consentement à la mesure d'audience.", None),
]
FIELD_NAMES = [f.name for f in FIELDS]
FIELD_BY_NAME = {f.name: f for f in FIELDS}

# Champs constants sur toute une session (user_id exclu : il peut passer de null à une valeur au begin_checkout)
SESSION_CONSTANT_FIELDS = [
    "distinct_id", "device_id", "session_id", "session_index", "platform", "device_type", "os_name", "os_version",
    "browser_name", "browser_version", "app_version", "screen_width", "screen_height", "connection_type",
    "language", "timezone", "geo_country", "geo_city", "utm_source", "utm_medium", "utm_campaign", "consent_analytics",
]

# --------------------------------------------------------------------------- propriétés
PAGE_TYPES = ["home", "category", "search_results", "product", "cart", "checkout_shipping", "checkout_payment", "order_confirmation"]
SORTS = ["relevance", "price_asc", "price_desc", "rating", "popularity"]
PAYMENT_TYPES = ["mobile_money", "cash_on_delivery", "card"]
SHIPPING_TIERS = ["livraison_domicile", "point_relais", "retrait_boutique"]
ERROR_TYPES = ["add_to_cart_failed", "page_load_timeout", "validation_error", "payment_failed", "payment_timeout"]

# nom -> (type, nullable, description)
PROPS = {
    "funnel_step": ("string", False, f"Étape du parcours : {', '.join(STEPS)}."),
    "landing_page": ("string", False, "Chemin de la page d'arrivée."),
    "is_first_session": ("bool", False, "Première session de l'utilisateur."),
    "page_title": ("string", False, "Titre de la page."),
    "page_type": ("string", False, f"Type de page : {', '.join(PAGE_TYPES)}."),
    "load_time_ms": ("int", False, "Durée de chargement de la page en ms."),
    "navigation_type": ("string", False, "navigate | back | reload."),
    "search_term": ("string", False, "Requête saisie."),
    "search_type": ("string", False, "typed | suggestion."),
    "query_length": ("int", False, "Longueur de la requête (caractères)."),
    "results_count": ("int", False, "Nombre total de résultats."),
    "page_number": ("int", False, "Numéro de page de résultats."),
    "results_per_page": ("int", False, "Résultats par page."),
    "sort_by": ("string", False, f"Tri courant : {', '.join(SORTS)}."),
    "sort_by_previous": ("string", False, "Tri précédent."),
    "active_filters": ("object", False, "Filtres actifs {brand, color, price_max, price_min, rating_min, in_stock}."),
    "result_item_ids": ("array", False, "item_id des résultats affichés (page 1, 20 max), dans l'ordre d'affichage."),
    "item_list_name": ("string", False, "Nom de la liste d'articles (GA4)."),
    "has_active_filters": ("bool", False, "Des filtres sont actifs lors de l'affichage."),
    "suggestions_shown": ("bool", False, "Des suggestions alternatives sont proposées."),
    "filter_name": ("string", False, "brand | color | price_max | price_min | rating_min | in_stock | all."),
    "filter_value": ("string", False, "Valeur du filtre (texte) ; `*` pour clear_all."),
    "action": ("string", False, "add | remove | clear_all."),
    "results_count_before": ("int", False, "Résultats avant l'action."),
    "results_count_after": ("int", False, "Résultats après l'action."),
    "index": ("int", False, "Position (1-based) de l'article dans la liste affichée."),
    "currency": ("string", False, "Devise (XOF)."),
    "value": ("int", False, "Valeur monétaire de l'événement en XOF : somme prix x quantité des `items` (hors livraison et taxes, sémantique GA4)."),
    "items": ("array", False, "Articles GA4 : item_id, item_name, item_brand, item_category, item_category2, item_variant, price (unitaire XOF), quantity."),
    "availability": ("string", False, "Disponibilité affichée (in_stock)."),
    "attempt": ("int", False, "Numéro de tentative de l'opération (1 = première)."),
    "cart_value": ("int", False, "Valeur du panier APRÈS l'opération (XOF)."),
    "cart_item_count": ("int", False, "Nombre total d'unités dans le panier."),
    "result": ("string", False, "Résultat de l'opération (success | validated | submitted)."),
    "shipping_tier": ("string", False, f"Mode de livraison : {', '.join(SHIPPING_TIERS)}."),
    "shipping": ("int", False, "Frais de livraison (XOF)."),
    "tax": ("int", False, "TVA incluse indicative (XOF)."),
    "total_amount": ("int", False, "Montant réglé = value + shipping (XOF)."),
    "payment_type": ("string", True, f"Mode de paiement : {', '.join(PAYMENT_TYPES)}."),
    "wallet_operator": ("string", True, "Opérateur de mobile money simulé (operateur_A/B/C), null sinon."),
    "payment_attempts": ("int", False, "Nombre de tentatives de paiement de la commande."),
    "transaction_id": ("string", False, "Identifiant de commande (unique)."),
    "step": ("string", False, "Étape du checkout : shipping | payment."),
    "error_type": ("string", False, f"Type d'erreur : {', '.join(ERROR_TYPES)}."),
    "error_code": ("string", False, "Code d'erreur applicatif."),
    "error_field": ("string", True, "Champ de formulaire en erreur (validation_error), null sinon. Aucune valeur saisie n'est collectée."),
    "http_status": ("int", True, "Statut HTTP si applicable (null pour erreur réseau/validation locale)."),
    "item_id": ("string", True, "Article concerné (app_error)."),
    "response_time_ms": ("int", False, "Délai de réponse / d'expiration en ms."),
}

PROP_ENUMS = {
    "funnel_step": STEPS, "page_type": PAGE_TYPES, "navigation_type": ["navigate", "back", "reload"],
    "search_type": ["typed", "suggestion"], "sort_by": SORTS, "sort_by_previous": SORTS,
    "action": ["add", "remove", "clear_all"],
    "filter_name": ["brand", "color", "price_max", "price_min", "rating_min", "in_stock", "all"],
    "currency": [CURRENCY], "payment_type": PAYMENT_TYPES, "shipping_tier": SHIPPING_TIERS,
    "step": ["shipping", "payment"], "error_type": ERROR_TYPES, "result": ["success", "validated", "submitted"],
}

ITEM_KEYS = ["item_id", "item_name", "item_brand", "item_category", "item_category2", "item_variant", "price", "quantity"]

Event = namedtuple("Event", "name ga4 description required")

EVENTS = [
    Event("session_start", "session_start (GA4)", "Début de session.", ["funnel_step", "landing_page", "is_first_session"]),
    Event("page_view", "page_view (GA4) / screen_view (apps)", "Affichage d'une page ou d'un écran. Porte le temps de chargement.",
          ["funnel_step", "page_type", "page_title", "load_time_ms", "navigation_type"]),
    Event("search_submitted", "search (GA4)", "Soumission d'une recherche.", ["funnel_step", "search_term", "search_type", "query_length"]),
    Event("search_results_viewed", "view_item_list (GA4)", "Résultats (>= 1) affichés.",
          ["funnel_step", "search_term", "results_count", "page_number", "results_per_page", "sort_by", "active_filters",
           "result_item_ids", "load_time_ms", "item_list_name"]),
    Event("search_no_results", "personnalisé", "Zéro résultat (émis À LA PLACE de search_results_viewed). has_active_filters=true si les filtres sont en cause.",
          ["funnel_step", "search_term", "results_count", "active_filters", "has_active_filters", "suggestions_shown", "load_time_ms"]),
    Event("filter_applied", "personnalisé", "Ajout/retrait d'un filtre ou réinitialisation.",
          ["funnel_step", "search_term", "filter_name", "filter_value", "action", "active_filters",
           "results_count_before", "results_count_after", "result_item_ids"]),
    Event("sort_changed", "personnalisé", "Changement de tri.",
          ["funnel_step", "search_term", "sort_by_previous", "sort_by", "results_count", "result_item_ids"]),
    Event("select_item", "select_item (GA4)", "Clic sur un résultat.", ["funnel_step", "item_list_name", "index", "items", "search_term"]),
    Event("view_item", "view_item (GA4)", "Fiche produit affichée.", ["funnel_step", "currency", "value", "items", "availability", "load_time_ms"]),
    Event("add_to_cart", "add_to_cart (GA4)", "Ajout RÉUSSI au panier (un échec produit un app_error, pas un add_to_cart).",
          ["funnel_step", "currency", "value", "items", "attempt", "cart_value", "cart_item_count", "result"]),
    Event("remove_from_cart", "remove_from_cart (GA4)", "Retrait d'un article.",
          ["funnel_step", "currency", "value", "items", "cart_value", "cart_item_count"]),
    Event("view_cart", "view_cart (GA4)", "Panier affiché (contenu complet).", ["funnel_step", "currency", "value", "items", "cart_item_count"]),
    Event("begin_checkout", "begin_checkout (GA4)", "Début de la validation de commande.", ["funnel_step", "currency", "value", "items", "cart_item_count"]),
    Event("add_shipping_info", "add_shipping_info (GA4)", "Étape livraison validée.",
          ["funnel_step", "currency", "value", "items", "shipping_tier", "shipping", "attempt", "result"]),
    Event("add_payment_info", "add_payment_info (GA4)", "Mode de paiement soumis (une par tentative de paiement).",
          ["funnel_step", "currency", "value", "items", "payment_type", "wallet_operator", "shipping", "total_amount", "attempt", "result"]),
    Event("checkout_error", "personnalisé", "Erreur pendant la commande : validation de formulaire ou échec/expiration de paiement.",
          ["funnel_step", "step", "error_type", "error_code", "error_field", "attempt", "payment_type", "currency", "cart_value", "http_status"]),
    Event("purchase", "purchase (GA4)", "Commande confirmée.",
          ["funnel_step", "transaction_id", "currency", "value", "tax", "shipping", "total_amount", "items", "payment_type",
           "shipping_tier", "payment_attempts", "result"]),
    Event("app_error", "personnalisé (exception GA4)", "Erreur technique côté application : échec d'ajout au panier, expiration de chargement de page.",
          ["funnel_step", "error_type", "error_code", "http_status", "item_id", "attempt", "response_time_ms"]),
]
EVENT_NAMES = [e.name for e in EVENTS]
EVENT_BY_NAME = {e.name: e for e in EVENTS}

TYPE_CHECKS = {
    "string": lambda v: isinstance(v, str),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "bool": lambda v: isinstance(v, bool),
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "timestamp": lambda v: isinstance(v, str),
}


def render_data_dictionary_md() -> str:
    out = [
        "# Dictionnaire de données — événements synthétiques UX",
        "",
        f"Version du schéma : **{SCHEMA_VERSION}**. Fichier généré automatiquement depuis `src/event_schema.py` "
        "(`python -m src.event_schema --write docs/data_dictionary.md`).",
        "",
        "> **Données 100 % synthétiques.** Aucune donnée personnelle, adresse IP, e-mail, numéro de téléphone ou information bancaire réels.",
        "",
        "Chaque ligne du JSONL est un objet : champs communs (ci-dessous) + objet `properties`. "
        "Les dates sont en UTC (`YYYY-MM-DDTHH:MM:SS.mmmZ`). Les montants sont des entiers en XOF.",
        "",
        "## 1. Champs communs",
        "",
    ]
    group = None
    for f in FIELDS:
        if f.group != group:
            group = f.group
            out += ["", f"### {group}", "", "| Champ | Type | Null ? | Valeurs | Description |", "|---|---|---|---|---|"]
        allowed = ", ".join(f.allowed) if f.allowed else ""
        out.append(f"| `{f.name}` | {f.dtype} | {'oui' if f.nullable else 'non'} | {allowed} | {f.description} |")
    out += ["", "## 2. Objet `properties` — dictionnaire des propriétés", "",
            "| Propriété | Type | Null ? | Description |", "|---|---|---|---|"]
    for name, (t, n, d) in PROPS.items():
        out.append(f"| `{name}` | {t} | {'oui' if n else 'non'} | {d} |")
    out += ["", "Les articles (`items`) suivent GA4 : " + ", ".join(f"`{k}`" for k in ITEM_KEYS) +
            ". `item_variant` est null pour les produits sans couleur.", "",
            "## 3. Événements", ""]
    for e in EVENTS:
        out += [f"### `{e.name}`", "", f"- **Équivalent** : {e.ga4}", f"- **Description** : {e.description}",
                "- **Propriétés** : " + ", ".join(f"`{p}`" for p in e.required), ""]
    out += [
        "## 4. Sémantiques importantes", "",
        "- **Cohérence GA4** : `value` = somme prix x quantité ; `shipping` et `tax` sont séparés ; `total_amount` = `value` + `shipping`.",
        "- **add_to_cart** n'est émis qu'en cas de succès. Un échec produit `app_error` (`error_type=add_to_cart_failed`) ; "
        "les clics répétés se lisent via `attempt`.",
        "- **Abandon** : il n'existe pas d'événement `session_end`. L'abandon doit être inféré depuis l'absence d'événements ultérieurs.",
        "- **Identification** : `user_id` est null pour les anonymes ; pour les inscrits non connectés au départ, il apparaît à partir de `begin_checkout`.",
        "- **Sans consentement** (`consent_analytics=false`) : mesure cookieless, `distinct_id`/`device_id` propres à la session, `user_id` null.",
        "- **Livraison des événements** : `collector_timestamp` >= `event_timestamp`. Le fichier est ordonné par réception : "
        "des événements en retard arrivent après des événements plus récents, et des doublons (même `event_id`) existent. "
        "Utiliser `event_index` pour l'ordre de production et dédoublonner sur `event_id`.",
        "- **Aucune vérité terrain dans le flux** : scénario, problème injecté et issue attendue sont uniquement dans `reference/ground_truth_sessions.csv`.",
        "",
    ]
    return "\n".join(out)


if __name__ == "__main__":
    import argparse
    import pathlib

    ap = argparse.ArgumentParser()
    ap.add_argument("--write", help="chemin du fichier Markdown à écrire")
    a = ap.parse_args()
    md = render_data_dictionary_md()
    if a.write:
        pathlib.Path(a.write).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(a.write).write_text(md, encoding="utf-8")
    else:
        print(md)
