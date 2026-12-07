# synthetic_ux_data — générateur de données synthétiques UX (boutique e-commerce fictive, XOF)

Générateur **reproductible, paramétrable et streamé** de traces de navigation pour un mémoire de Master II
(Big Data & expérience utilisateur). Il produit des événements de type PostHog / GA4 pour le parcours

> arrivée → recherche → résultats → fiche produit → ajout au panier → validation de la commande

avec 7 scénarios comportementaux (dont 6 avec une difficulté UX volontaire), une **vérité terrain séparée**,
des défauts de livraison d'événements (retards, désordre, doublons) et des contrôles qualité automatiques.

> ⚠️ **Données 100 % synthétiques.** Les proportions, délais et comportements sont des *hypothèses de simulation*,
> pas des statistiques sur de vrais utilisateurs. Aucune donnée personnelle (ni IP, e-mail, téléphone, carte).

## 1. Démarrage rapide

```bash
pip install -r requirements.txt          # numpy + PyYAML suffisent ; pyarrow pour le Parquet
python -m src.generator                  # 5 000 sessions, seed 42 -> data/
python -m src.validators --data-dir data # (relance les contrôles ; déjà exécutés après génération)
python -m unittest discover -s tests -v  # tests automatiques
```

Rien n'est lancé côté Docker, Kafka, Flink, Spark ou ClickHouse : la génération est 100 % locale.

### Générer différents volumes (aucune modification de code)

```bash
python -m src.generator --sessions 5000   --seed 42 --output-dir data              # ~90 k événements, ~100 Mo
python -m src.generator --sessions 100000 --seed 42 --output-dir data_100k         # ~1,8 M événements, ~2 Go
python -m src.generator --sessions 500000 --seed 42 --output-dir data_500k --compress   # ~9 M événements (.jsonl.gz)
python -m src.generator --sessions 20000 --start 2026-10-01 --end 2026-10-31 --output-dir data_oct
python -m src.generator --set scenario_mix.S1_NORMAL=0.6 --set behavior.natural_abandon_rate=0   # surcharge pointée
python -m src.generator --config ma_config.yaml                                     # YAML partiel fusionné aux défauts
```

Options : `--sessions --seed --start --end --output-dir --config --set clé=valeur --no-parquet --compress --no-validate`.

## 2. Arborescence

```
synthetic_ux_data/
├── config/generation_config.yaml    # TOUS les paramètres (seed, période, mix de scénarios, comportements, livraison…)
├── src/
│   ├── generator.py   # orchestration, arrivées, livraison des événements, écriture en flux, CLI
│   ├── scenarios.py   # simulateur de session + 7 scénarios + règles de détection de référence
│   ├── event_schema.py# schéma (source unique) + génération du dictionnaire de données
│   ├── catalog.py     # catalogue fictif (258 produits, XOF) + moteur de recherche à vrais comptes de résultats
│   ├── population.py  # utilisateurs pseudonymisés, terminaux, géographie UEMOA, acquisition
│   ├── sinks.py       # JSONL(.gz) + SHA-256, CSV, Parquet (pyarrow optionnel)
│   └── validators.py  # 17 contrôles qualité (volontaire vs accidentel)
├── scripts/  replay_to_kafka.py · show_session.py · evaluate_detection.py
├── sql/clickhouse_schema.sql
├── docs/data_dictionary.md          # champs et événements (généré depuis le schéma)
├── tests/test_data_quality.py
└── data/
    ├── raw/events.jsonl             # flux d'événements, ordonné par réception
    ├── analytical/events.parquet    # (si pyarrow)
    ├── reference/                   # ground_truth_sessions.csv · product_catalog.csv · delivery_anomalies.csv
    │                                #   scenario_definitions.csv · detection_rules.csv
    └── reports/                     # generation_manifest.json · quality_report.json
```

## 3. Modèle d'événements

Ligne JSONL = champs communs plats (identifiants, contexte technique, UTM, consentement) + objet `properties`.
18 événements : les 17 demandés (`session_start`, `page_view`, `search_submitted`, `search_results_viewed`, `search_no_results`,
`filter_applied`, `sort_changed`, `select_item`, `view_item`, `add_to_cart`, `remove_from_cart`, `view_cart`, `begin_checkout`,
`add_shipping_info`, `add_payment_info`, `checkout_error`, `purchase`) + 1 personnalisé : **`app_error`** (échec d'ajout au panier,
expiration de chargement). Sémantique GA4 : `items[]`, `value` = Σ prix×quantité, `shipping` et `tax` séparés.
Détails : [`docs/data_dictionary.md`](docs/data_dictionary.md).

Choix à connaître :
- `add_to_cart` = **succès** uniquement ; un échec émet `app_error` (`attempt` rend visibles les clics répétés).
- Pas de `session_end` : **l'abandon doit être inféré** (absence d'événements ultérieurs).
- `search_no_results` remplace `search_results_viewed` quand il n'y a aucun résultat.
- Le temps de chargement est porté par `page_view.load_time_ms` (et répété sur `search_results_viewed` / `view_item`).
- Identification : anonymes, connectés dès le début, ou identifiés à `begin_checkout`. Sans consentement : mesure sans cookie
  (`distinct_id` propre à la session, `user_id` null).
- Aucune valeur de formulaire n'est collectée (seulement le nom du champ en erreur).

## 4. Scénarios et vérité terrain

| scenario_id | Difficulté simulée | Règle de détection de référence |
|---|---|---|
| S1_NORMAL (45 %) | aucune (variantes : tri, filtre raisonnable, retour arrière, 2ᵉ article, retrait) | NONE |
| S2_SEARCH_NO_RESULTS (11 %) | requête fautive/hors catalogue → 0 résultat → reformulation | R01 `search_no_results` sans filtre actif |
| S3_FILTER_OVERRESTRICTION (9 %) | ≥ 3 filtres → ≤ 2 résultats (ou 0) | R02 |
| S4_SLOW_LOADING (12 %) | page lente (> 3 000 ms) ou expiration + rechargement | R03 |
| S5_ADD_TO_CART_FAILURE (8 %) | 1–4 échecs d'ajout, clics répétés | R04 |
| S6_CHECKOUT_FORM_DIFFICULTY (8 %) | erreurs de formulaire livraison/paiement | R05 |
| S7_PAYMENT_FAILURE (7 %) | refus/expiration, nouvelle tentative (autre mode possible) | R06 |

Un utilisateur en difficulté n'abandonne pas systématiquement : la probabilité de récupération est configurable
(`behavior.recovery_rate`, ajustée par type de terminal), et une part des récupérés abandonne plus tard sans lien avec la difficulté.

`data/reference/ground_truth_sessions.csv` (**jamais** dans le flux) : `session_id, scenario_id, primary_issue, issue_stage,
expected_friction, expected_outcome, expected_detection_rule` + colonnes utiles : `recovered, attempts, final_stage, n_events`.

**Contrôle négatif** : `behavior.natural_abandon_rate` (10 % par défaut) fait abandonner une part des S1 *sans friction*
(`expected_friction=false`, `expected_outcome=abandon`) pour vérifier qu'un détecteur ne confond pas abandon et friction.
Mettre 0 pour des S1 100 % convertis.

Évaluer votre système : `python scripts/evaluate_detection.py --detections mes_detections.csv`
(colonnes `session_id,detected_friction[,detected_rule]`).

## 5. Défauts de livraison volontaires (anomalies déclarées)

`collector_timestamp` ≥ `event_timestamp` (UTC, ms). Le fichier est **ordonné par réception** : ~3 % d'événements arrivent très en
retard (10 s – 30 min) donc après des événements plus récents ; ~1,2 % sont des **doublons** (même `event_id`).
Ils sont listés dans `reference/delivery_anomalies.csv` (pas dans le flux) pour que le rapport qualité les distingue des erreurs accidentelles.
Dédoublonner sur `event_id` ; ordre de production = `event_index`. Paramètres : section `delivery` de la config.

## 6. Contrôles qualité (`reports/quality_report.json`)

17 contrôles C01–C17 : champs obligatoires, types/énumérations/valeurs impossibles, dates UTC et période, collecteur ≥ événement,
unicité des `event_id`, cohérence identifiants/sessions, ordre de production, événements obligatoires, ordre logique du parcours,
rejeu des paniers/commandes (prix du catalogue, totaux, TVA), correspondance vérité terrain, **observabilité de la vérité terrain**
(chaque friction annoncée est bien visible, les S1 ne déclenchent aucune règle), distribution des scénarios, volume vs manifeste (+ SHA-256),
retards déclarés, **absence de fuite de vérité terrain** dans le flux, absence de PII (balayage des champs textuels libres).
Statut `FAIL` uniquement pour les erreurs *accidentelles* ; les anomalies volontaires sont comptées à part.
Les contrôles sont eux-mêmes testés : `tests/` corrompt des données et vérifie que la validation échoue.

La validation relit les fichiers (pas la mémoire du générateur) ; au-delà de ~120 000 événements elle partitionne par session sur disque
(≈ 10 000 événements/s, ≈ 0,8 Go de RAM).

## 7. Lire et exploiter les données

```python
import json, gzip, pandas as pd
# lecture progressive (un événement par ligne)
with open("data/raw/events.jsonl", encoding="utf-8") as fh:
    for line in fh:
        ev = json.loads(line)          # ev["event_name"], ev["properties"]["load_time_ms"], ...

# pandas par blocs, dédoublonnage sur event_id
for chunk in pd.read_json("data/raw/events.jsonl", lines=True, chunksize=50_000):
    chunk = chunk.drop_duplicates("event_id").sort_values(["session_id", "event_index"])
```

### Kafka (préparation ; n'envoie rien sans votre commande, ne démarre aucun conteneur)
```bash
python scripts/replay_to_kafka.py --input data/raw/events.jsonl --dry-run --limit 3          # simulation
pip install kafka-python
python scripts/replay_to_kafka.py --input data/raw/events.jsonl --bootstrap localhost:9092 \
       --topic synthetic-ux-events --speed 0            # --speed 60 = rejeu 60× plus rapide que le temps réel
```
Le topic par défaut est `synthetic-ux-events` (≠ `ux-events`) : le schéma ci-dessus est **différent** de celui d'un job Flink existant
(ex. un job qui attend des champs de type rage-click/latence/HTTP) ; adaptez la lecture ou ajoutez une étape de normalisation.
Clé de message = `session_id`.

### ClickHouse (script fourni, **non exécuté** dans l'environnement de génération)
```bash
clickhouse-client --multiquery < sql/clickhouse_schema.sql          # base dédiée ux_synth
clickhouse-client --query "INSERT INTO ux_synth.events_raw SETTINGS input_format_json_read_objects_as_strings=1, date_time_input_format='best_effort' FORMAT JSONEachRow" < data/raw/events.jsonl
clickhouse-client --query "INSERT INTO ux_synth.ground_truth_sessions FORMAT CSVWithNames" < data/reference/ground_truth_sessions.csv
# ou Parquet : ... "INSERT INTO ux_synth.events_raw FORMAT Parquet" < data/analytical/events.parquet
```
Avec Docker : `docker exec -i <conteneur_clickhouse> clickhouse-client ...` (à vous de l'exécuter). La vue `ux_synth.events` est dédoublonnée.
Les `properties` sont du JSON en texte (`JSONExtractUInt(properties,'load_time_ms')`, …).

### Spark 3.3.2 (Parquet)
```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("ux-synth").getOrCreate()
ev = spark.read.parquet("data/analytical/events.parquet").dropDuplicates(["event_id"])
slow = (ev.filter(F.col("event_name") == "page_view")
          .withColumn("load_ms", F.get_json_object("properties", "$.load_time_ms").cast("int"))
          .filter("load_ms > 3000"))
# ou directement le JSONL : spark.read.json("data/raw/events.jsonl")
```
Pas de pyarrow ? `python -m src.sinks data/raw/events.jsonl data/analytical/events.parquet` après `pip install pyarrow`.

## 8. Reproductibilité

Même `seed` + mêmes paramètres + même version ⇒ fichier `events.jsonl` **identique octet pour octet** (SHA-256 dans le manifeste ;
vérifié indépendamment de `PYTHONHASHSEED`). Le catalogue a sa propre graine (`catalog_seed`). Les sessions sont dérivées
individuellement de (seed, index) : la montée en volume ne change pas le programme.
Performances mesurées (1 cœur) : ~25 000 événements/s, ~50 Mo de RAM pour le générateur quelle que soit la taille.

## 9. Hypothèses et limites (à citer dans le mémoire)

- Tous les comportements sont **modélisés** (lois log-normales des délais, probabilités de récupération, mix d'appareils/pays/acquisition) ;
  ils ne représentent pas des consommateurs réels. Les paramètres ne sont pas calibrés sur des données observées.
- Le jeu est centré sur le parcours étudié : les sessions *sans* intention d'achat (simple navigation) sont absentes, donc les taux de conversion
  sont gonflés et non comparables à des taux réels.
- Les frictions sont **propres et exclusives** (une seule difficulté par session, signaux nets, aucune friction « parasite » dans S1) :
  la détection est plus facile que sur du trafic réel. Les règles de référence atteignent 100 % de précision/rappel *par construction*.
- Panier non persistant entre sessions ; pas de stock réel, de promotions ni de page 2 de résultats ; horaires d'arrivée générés en UTC
  (la plupart des pays ciblés sont en UTC+0) ; un utilisateur peut très rarement avoir deux sessions qui se chevauchent.
- Les noms de marques sont fictifs ; les prix XOF sont plausibles mais inventés.
- Ces données ne permettent **pas** de conclure à une amélioration réelle de l'expérience utilisateur : elles servent à tester un dispositif
  de collecte/détection et ses performances techniques.

## 10. Statut de vérification (honnêteté expérimentale)

Exécuté et vérifié dans l'environnement de développement : génération, contrôles qualité C01–C17 (PASS sur 5 000, 40 000 sessions),
reproductibilité, tests unitaires, scripts Kafka en `--dry-run`, évaluation de référence.
**Non exécuté** (outil absent) : écriture/lecture Parquet (pyarrow), envoi Kafka réel, chargement ClickHouse, lecture Spark.
Ces chemins sont écrits avec soin mais à valider chez vous (le test Parquet de `tests/` s'active automatiquement si pyarrow est installé).
