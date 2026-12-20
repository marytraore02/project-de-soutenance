# Job Flink REES46 : motifs comportementaux

Job **nouveau et indépendant** : `UxFrictionJob` et `deploy-job.sh` ne sont pas modifiés et ne sont pas utilisés.

Chaîne : topic Kafka `rees46-events` → état par session (clé `user_session`) → motifs → ClickHouse `rees46.pattern_matches`.

## Ce que fait le job

| Motif | Clé | Moment d'émission | Définition (identique au moteur Python) |
|---|---|---|---|
| `repeated_view` | session + produit | dès l'`add` du produit (répétition terminée), sinon fin de flux | vues avant le premier `add`, ligne si compte ≥ `--min-repeat` (2) |
| `cart_without_observed_purchase` | session + produit | fin de flux | au moins un `add`, aucun `purchase` après le premier `add` |
| `item_alternation` | session | fin de flux | retour vers un produit déjà vu après un autre produit, une ligne par session |

- **Une ligne par clé**, avec compte, première et dernière ligne source : exactement la forme des `pattern_matches_*.parquet` du moteur Python (`case_id` devient `user_session`, `item_id` devient `product_id`). Les seuils 3 et 4 de `repeated_view` se lisent avec `event_count >= 3` / `>= 4`.
- **Source bornée** : le job lit le topic du début jusqu'à sa fin au démarrage puis se termine. À la fin, Flink émet le filigrane final, qui déclenche un minuteur de temps d'événement par session (`Long.MAX_VALUE`) : c'est ce qui émet les motifs « sans issue observée ». Une version avec délai d'inactivité reste possible plus tard (avec ses écarts documentés).
- **Ordre** : le producteur envoie dans l'ordre a(horodatage, rang de l'action, `source_row`) avec la clé `user_session` : une session reste dans une seule partition, donc son ordre est conservé. Le job **vérifie** cette hypothèse (compteur `events_out_of_order`, attendu 0).
- **`remove_from_cart`** : action déclarée mais sans effet ici (aucune donnée en octobre/novembre 2019, et les trois motifs ne l'utilisent pas). Les règles `add_then_remove` et `add_remove_add` sont reportées côté Flink.
- Pas de bibliothèque CEP : ces motifs demandent des comptes et des fermetures par produit, plus simples et plus sûrs en état par clé explicite. `flink-cep` n'est donc pas nécessaire.
- Garantie d'écriture : **au moins une fois**. Chaque lancement a un `run_id` ; après un échec, relancer (nouveau `run_id`) et ignorer ou supprimer l'ancien run.

## Lancer

```bash
# depuis la racine du dépôt (rejeu Kafka déjà fait, schéma ClickHouse déjà créé)
flink/scripts/run-rees46-job.sh                       # options : --parallelism 2 --min-repeat 2 --no-sink ...
```
Le script vérifie l'environnement, compile, copie le jar, lance le job et affiche les comptes par motif. Il n'annule aucun job.
Réglages : `--bootstrap kafka:9092`, `--topic rees46-events`, `--clickhouse-url http://clickhouse-connect-clickhouse-server:8123`, `--ch-user`, `--ch-password` (ou variables `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`), `--no-sink` (ne rien écrire ; compteurs `matches_*` visibles dans l'interface Flink, http://localhost:8082).

## Vérifier : critère de réussite de l'étape 4

```bash
cd python
python -m rees46.compare_with_clickhouse data/processed/pattern_matches_clean_events_2019-10_sample2pct.parquet --run-id <run_id>
```
Résultat attendu : `IDENTIQUE` (chaque ligne du moteur Python existe exactement une fois dans ClickHouse, et inversement). Cibles de comptes sur l'échantillon de 2 % d'octobre : `repeated_view` 158 311 lignes (≥3 : 48 243, ≥4 : 19 061), `cart_without_observed_purchase` 6 527, `item_alternation` 25 808.

## Tests (sans Kafka, Flink ni ClickHouse)

```bash
cd python && python -m unittest discover -s tests -v
```
- `test_flink_parity.py` : compile le code Java de détection (celui du job, sans dépendance Flink), rejoue des événements synthétiques passés par le **vrai producteur**, et compare ligne à ligne avec `pattern_engine` (3 mélanges d'actions, actions inconnues, seuils différents). Ignoré si `javac` est absent.
- `test_compare_with_clickhouse.py` : teste l'outil de comparaison avec un faux serveur HTTP.

## Limites connues

- Le job suppose le contrat de message du producteur (`source_row`, `event_ts_ms`, `event_type`, `product_id`, `category_id`, `price`, `user_session`). Un message hors contrat fait échouer le job (pas de valeur inventée).
- État conservé en mémoire pour toutes les sessions jusqu'à la fin du flux : suffisant pour l'échantillon de 2 %. Un mois complet demandera un délai d'inactivité ou RocksDB.
- Pas de points de contrôle : un échec se règle en relançant le rejeu borné.
