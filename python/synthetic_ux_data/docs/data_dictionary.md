# Dictionnaire de données — événements synthétiques UX

Version du schéma : **1.0.0**. Fichier généré automatiquement depuis `src/event_schema.py` (`python -m src.event_schema --write docs/data_dictionary.md`).

> **Données 100 % synthétiques.** Aucune donnée personnelle, adresse IP, e-mail, numéro de téléphone ou information bancaire réels.

Chaque ligne du JSONL est un objet : champs communs (ci-dessous) + objet `properties`. Les dates sont en UTC (`YYYY-MM-DDTHH:MM:SS.mmmZ`). Les montants sont des entiers en XOF.

## 1. Champs communs


### A. Identifiants

| Champ | Type | Null ? | Valeurs | Description |
|---|---|---|---|---|
| `event_id` | string | non |  | Identifiant unique de l'événement (UUID v4). Un doublon d'envoi (retry) conserve le MÊME event_id. |
| `event_name` | string | non |  | Nom de l'événement (voir section Événements). |
| `event_timestamp` | timestamp | non |  | Instant de l'action côté client, UTC, précision milliseconde (ISO 8601 `...Z`). |
| `collector_timestamp` | timestamp | non |  | Instant de réception par le collecteur, UTC, ms. Toujours >= event_timestamp ; peut être très postérieur (retards). |
| `distinct_id` | string | non |  | Identifiant pseudonymisé de l'utilisateur (stable entre ses sessions). Si consent_analytics=false : pseudonyme propre à la session (`anon_...`). |
| `user_id` | string | oui |  | Identifiant de compte pseudonymisé, présent uniquement quand l'utilisateur est identifié (connecté). Null avant identification et pour les anonymes. |
| `device_id` | string | non |  | Identifiant pseudonymisé du terminal (`tmp_...` propre à la session sans consentement). |
| `session_id` | string | non |  | Identifiant de session (opaque, n'encode aucune information de scénario). |
| `session_index` | int | non |  | Numéro d'ordre (1, 2, ...) de la session pour cet utilisateur. |
| `event_index` | int | non |  | Position de l'événement dans la session (0, 1, ...), dans l'ordre de PRODUCTION. |

### B. Contexte technique

| Champ | Type | Null ? | Valeurs | Description |
|---|---|---|---|---|
| `platform` | string | non | web, android, ios | Plateforme. |
| `device_type` | string | non | mobile, desktop, tablet | Type de terminal. |
| `os_name` | string | non | Android, iOS, iPadOS, Windows, macOS, Linux | Système d'exploitation. |
| `os_version` | string | non |  | Version du système. |
| `browser_name` | string | oui |  | Navigateur (null pour les applications Android/iOS). |
| `browser_version` | string | oui |  | Version majeure du navigateur. |
| `app_version` | string | oui |  | Version de l'application mobile (null sur le web). |
| `screen_width` | int | non |  | Largeur d'écran en pixels CSS. |
| `screen_height` | int | non |  | Hauteur d'écran en pixels CSS. |
| `connection_type` | string | non | wifi, 4g, 3g | Type de connexion réseau de la session. |
| `language` | string | non |  | Langue du navigateur/appareil (ex. fr-SN). |
| `timezone` | string | non |  | Fuseau IANA (ex. Africa/Dakar). |
| `geo_country` | string | non |  | Pays (ISO 3166-1 alpha-2), niveau général. |
| `geo_city` | string | non |  | Ville, niveau général (aucune localisation précise). |
| `page_url` | string | non |  | URL de la page/écran courant (domaine fictif `.example` ; `app://boutique-demo/...` pour les applications). |
| `page_path` | string | non |  | Chemin de la page courante, sans paramètres de requête. |
| `referrer` | string | oui |  | Référent : source externe sur la page d'arrivée, page précédente ensuite (web). Null pour les applications ou l'accès direct. |
| `utm_source` | string | oui |  | Source de campagne (constante sur la session). |
| `utm_medium` | string | oui |  | Médium de campagne. |
| `utm_campaign` | string | oui |  | Nom de campagne (fictif). |
| `consent_analytics` | bool | non |  | Consentement à la mesure d'audience. |

## 2. Objet `properties` — dictionnaire des propriétés

| Propriété | Type | Null ? | Description |
|---|---|---|---|
| `funnel_step` | string | non | Étape du parcours : arrival, search, results, product, cart, checkout, payment, confirmation. |
| `landing_page` | string | non | Chemin de la page d'arrivée. |
| `is_first_session` | bool | non | Première session de l'utilisateur. |
| `page_title` | string | non | Titre de la page. |
| `page_type` | string | non | Type de page : home, category, search_results, product, cart, checkout_shipping, checkout_payment, order_confirmation. |
| `load_time_ms` | int | non | Durée de chargement de la page en ms. |
| `navigation_type` | string | non | navigate | back | reload. |
| `search_term` | string | non | Requête saisie. |
| `search_type` | string | non | typed | suggestion. |
| `query_length` | int | non | Longueur de la requête (caractères). |
| `results_count` | int | non | Nombre total de résultats. |
| `page_number` | int | non | Numéro de page de résultats. |
| `results_per_page` | int | non | Résultats par page. |
| `sort_by` | string | non | Tri courant : relevance, price_asc, price_desc, rating, popularity. |
| `sort_by_previous` | string | non | Tri précédent. |
| `active_filters` | object | non | Filtres actifs {brand, color, price_max, price_min, rating_min, in_stock}. |
| `result_item_ids` | array | non | item_id des résultats affichés (page 1, 20 max), dans l'ordre d'affichage. |
| `item_list_name` | string | non | Nom de la liste d'articles (GA4). |
| `has_active_filters` | bool | non | Des filtres sont actifs lors de l'affichage. |
| `suggestions_shown` | bool | non | Des suggestions alternatives sont proposées. |
| `filter_name` | string | non | brand | color | price_max | price_min | rating_min | in_stock | all. |
| `filter_value` | string | non | Valeur du filtre (texte) ; `*` pour clear_all. |
| `action` | string | non | add | remove | clear_all. |
| `results_count_before` | int | non | Résultats avant l'action. |
| `results_count_after` | int | non | Résultats après l'action. |
| `index` | int | non | Position (1-based) de l'article dans la liste affichée. |
| `currency` | string | non | Devise (XOF). |
| `value` | int | non | Valeur monétaire de l'événement en XOF : somme prix x quantité des `items` (hors livraison et taxes, sémantique GA4). |
| `items` | array | non | Articles GA4 : item_id, item_name, item_brand, item_category, item_category2, item_variant, price (unitaire XOF), quantity. |
| `availability` | string | non | Disponibilité affichée (in_stock). |
| `attempt` | int | non | Numéro de tentative de l'opération (1 = première). |
| `cart_value` | int | non | Valeur du panier APRÈS l'opération (XOF). |
| `cart_item_count` | int | non | Nombre total d'unités dans le panier. |
| `result` | string | non | Résultat de l'opération (success | validated | submitted). |
| `shipping_tier` | string | non | Mode de livraison : livraison_domicile, point_relais, retrait_boutique. |
| `shipping` | int | non | Frais de livraison (XOF). |
| `tax` | int | non | TVA incluse indicative (XOF). |
| `total_amount` | int | non | Montant réglé = value + shipping (XOF). |
| `payment_type` | string | oui | Mode de paiement : mobile_money, cash_on_delivery, card. |
| `wallet_operator` | string | oui | Opérateur de mobile money simulé (operateur_A/B/C), null sinon. |
| `payment_attempts` | int | non | Nombre de tentatives de paiement de la commande. |
| `transaction_id` | string | non | Identifiant de commande (unique). |
| `step` | string | non | Étape du checkout : shipping | payment. |
| `error_type` | string | non | Type d'erreur : add_to_cart_failed, page_load_timeout, validation_error, payment_failed, payment_timeout. |
| `error_code` | string | non | Code d'erreur applicatif. |
| `error_field` | string | oui | Champ de formulaire en erreur (validation_error), null sinon. Aucune valeur saisie n'est collectée. |
| `http_status` | int | oui | Statut HTTP si applicable (null pour erreur réseau/validation locale). |
| `item_id` | string | oui | Article concerné (app_error). |
| `response_time_ms` | int | non | Délai de réponse / d'expiration en ms. |

Les articles (`items`) suivent GA4 : `item_id`, `item_name`, `item_brand`, `item_category`, `item_category2`, `item_variant`, `price`, `quantity`. `item_variant` est null pour les produits sans couleur.

## 3. Événements

### `session_start`

- **Équivalent** : session_start (GA4)
- **Description** : Début de session.
- **Propriétés** : `funnel_step`, `landing_page`, `is_first_session`

### `page_view`

- **Équivalent** : page_view (GA4) / screen_view (apps)
- **Description** : Affichage d'une page ou d'un écran. Porte le temps de chargement.
- **Propriétés** : `funnel_step`, `page_type`, `page_title`, `load_time_ms`, `navigation_type`

### `search_submitted`

- **Équivalent** : search (GA4)
- **Description** : Soumission d'une recherche.
- **Propriétés** : `funnel_step`, `search_term`, `search_type`, `query_length`

### `search_results_viewed`

- **Équivalent** : view_item_list (GA4)
- **Description** : Résultats (>= 1) affichés.
- **Propriétés** : `funnel_step`, `search_term`, `results_count`, `page_number`, `results_per_page`, `sort_by`, `active_filters`, `result_item_ids`, `load_time_ms`, `item_list_name`

### `search_no_results`

- **Équivalent** : personnalisé
- **Description** : Zéro résultat (émis À LA PLACE de search_results_viewed). has_active_filters=true si les filtres sont en cause.
- **Propriétés** : `funnel_step`, `search_term`, `results_count`, `active_filters`, `has_active_filters`, `suggestions_shown`, `load_time_ms`

### `filter_applied`

- **Équivalent** : personnalisé
- **Description** : Ajout/retrait d'un filtre ou réinitialisation.
- **Propriétés** : `funnel_step`, `search_term`, `filter_name`, `filter_value`, `action`, `active_filters`, `results_count_before`, `results_count_after`, `result_item_ids`

### `sort_changed`

- **Équivalent** : personnalisé
- **Description** : Changement de tri.
- **Propriétés** : `funnel_step`, `search_term`, `sort_by_previous`, `sort_by`, `results_count`, `result_item_ids`

### `select_item`

- **Équivalent** : select_item (GA4)
- **Description** : Clic sur un résultat.
- **Propriétés** : `funnel_step`, `item_list_name`, `index`, `items`, `search_term`

### `view_item`

- **Équivalent** : view_item (GA4)
- **Description** : Fiche produit affichée.
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `availability`, `load_time_ms`

### `add_to_cart`

- **Équivalent** : add_to_cart (GA4)
- **Description** : Ajout RÉUSSI au panier (un échec produit un app_error, pas un add_to_cart).
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `attempt`, `cart_value`, `cart_item_count`, `result`

### `remove_from_cart`

- **Équivalent** : remove_from_cart (GA4)
- **Description** : Retrait d'un article.
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `cart_value`, `cart_item_count`

### `view_cart`

- **Équivalent** : view_cart (GA4)
- **Description** : Panier affiché (contenu complet).
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `cart_item_count`

### `begin_checkout`

- **Équivalent** : begin_checkout (GA4)
- **Description** : Début de la validation de commande.
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `cart_item_count`

### `add_shipping_info`

- **Équivalent** : add_shipping_info (GA4)
- **Description** : Étape livraison validée.
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `shipping_tier`, `shipping`, `attempt`, `result`

### `add_payment_info`

- **Équivalent** : add_payment_info (GA4)
- **Description** : Mode de paiement soumis (une par tentative de paiement).
- **Propriétés** : `funnel_step`, `currency`, `value`, `items`, `payment_type`, `wallet_operator`, `shipping`, `total_amount`, `attempt`, `result`

### `checkout_error`

- **Équivalent** : personnalisé
- **Description** : Erreur pendant la commande : validation de formulaire ou échec/expiration de paiement.
- **Propriétés** : `funnel_step`, `step`, `error_type`, `error_code`, `error_field`, `attempt`, `payment_type`, `currency`, `cart_value`, `http_status`

### `purchase`

- **Équivalent** : purchase (GA4)
- **Description** : Commande confirmée.
- **Propriétés** : `funnel_step`, `transaction_id`, `currency`, `value`, `tax`, `shipping`, `total_amount`, `items`, `payment_type`, `shipping_tier`, `payment_attempts`, `result`

### `app_error`

- **Équivalent** : personnalisé (exception GA4)
- **Description** : Erreur technique côté application : échec d'ajout au panier, expiration de chargement de page.
- **Propriétés** : `funnel_step`, `error_type`, `error_code`, `http_status`, `item_id`, `attempt`, `response_time_ms`

## 4. Sémantiques importantes

- **Cohérence GA4** : `value` = somme prix x quantité ; `shipping` et `tax` sont séparés ; `total_amount` = `value` + `shipping`.
- **add_to_cart** n'est émis qu'en cas de succès. Un échec produit `app_error` (`error_type=add_to_cart_failed`) ; les clics répétés se lisent via `attempt`.
- **Abandon** : il n'existe pas d'événement `session_end`. L'abandon doit être inféré depuis l'absence d'événements ultérieurs.
- **Identification** : `user_id` est null pour les anonymes ; pour les inscrits non connectés au départ, il apparaît à partir de `begin_checkout`.
- **Sans consentement** (`consent_analytics=false`) : mesure cookieless, `distinct_id`/`device_id` propres à la session, `user_id` null.
- **Livraison des événements** : `collector_timestamp` >= `event_timestamp`. Le fichier est ordonné par réception : des événements en retard arrivent après des événements plus récents, et des doublons (même `event_id`) existent. Utiliser `event_index` pour l'ordre de production et dédoublonner sur `event_id`.
- **Aucune vérité terrain dans le flux** : scénario, problème injecté et issue attendue sont uniquement dans `reference/ground_truth_sessions.csv`.
