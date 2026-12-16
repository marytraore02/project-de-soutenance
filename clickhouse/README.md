AIDE-MÉMOIRE — COMMANDES ESSENTIELLES CLICKHOUSE
================================================

Ce fichier regroupe les commandes de base pour administrer une base ClickHouse,
consulter et manipuler les données, et utiliser ClickHouse depuis Docker Compose.

Les exemples utilisent la base et la table de ton projet :
  Base   : ux_analytics
  Table  : raw_events

Adapte les noms selon ton projet. Les commandes SQL se terminent par un point-virgule.


1. SE CONNECTER À CLICKHOUSE
----------------------------

Depuis un conteneur Docker Compose nommé « clickhouse » :

  docker compose exec clickhouse clickhouse-client

Exécuter une requête directement depuis le terminal :

  docker compose exec clickhouse clickhouse-client --query "SELECT version()"

Exécuter une requête depuis le terminal sans ouvrir le client interactif :

  docker compose exec clickhouse clickhouse-client --query "SHOW DATABASES"

Si le fichier Compose n'est pas dans le dossier courant, préciser son chemin :

  docker compose -f /chemin/vers/compose.yaml exec clickhouse clickhouse-client

Commandes Docker utiles :

  docker compose ps                         # état des services
  docker compose logs -f clickhouse         # suivre les journaux ClickHouse
  docker compose restart clickhouse         # redémarrer ClickHouse


2. INFORMATIONS GÉNÉRALES
-------------------------

  SELECT version();                         # version de ClickHouse
  SELECT now();                             # date et heure du serveur
  SELECT currentDatabase();                 # base actuellement sélectionnée
  SELECT currentUser();                     # utilisateur courant


3. BASES DE DONNÉES
-------------------

  SHOW DATABASES;                           # lister les bases
  CREATE DATABASE IF NOT EXISTS ma_base;     # créer une base
  USE ma_base;                              # sélectionner une base
  SHOW TABLES;                              # lister les tables de la base courante
  SHOW TABLES FROM ux_analytics;            # lister les tables d'une base précise
  DROP DATABASE ma_base;                    # supprimer une base et ses tables

ATTENTION : DROP DATABASE supprime la base et ses données. Vérifier le nom avant
l'exécution. Ne pas supprimer une base utilisée par une application ou un flux.


4. TABLES : CONSULTER LA STRUCTURE
----------------------------------

  SHOW TABLES FROM ux_analytics;
  DESCRIBE TABLE ux_analytics.raw_events;   # colonnes et types
  SHOW CREATE TABLE ux_analytics.raw_events;# définition complète de la table
  EXISTS TABLE ux_analytics.raw_events;     # vérifier l'existence (résultat 0 ou 1)

Créer une table (exemple simple) :

  CREATE TABLE IF NOT EXISTS ux_analytics.exemple
  (
      id UInt64,
      event_type String,
      event_time DateTime
  )
  ENGINE = MergeTree
  ORDER BY (event_time, id);

Supprimer une table et sa structure :

  DROP TABLE ux_analytics.exemple;

Supprimer seulement si la table existe :

  DROP TABLE IF EXISTS ux_analytics.exemple;


5. LIRE ET RECHERCHER DES DONNÉES (SELECT)
------------------------------------------

  SELECT * FROM ux_analytics.raw_events;                 # toutes les lignes
  SELECT * FROM ux_analytics.raw_events LIMIT 100;       # limiter à 100 lignes
  SELECT COUNT(*) FROM ux_analytics.raw_events;          # nombre de lignes
  SELECT DISTINCT event_type FROM ux_analytics.raw_events; # valeurs distinctes

Choisir certaines colonnes :

  SELECT event_id, user_id, event_type
  FROM ux_analytics.raw_events
  LIMIT 20;

Filtrer les résultats :

  SELECT * FROM ux_analytics.raw_events
  WHERE event_type = 'click';

  SELECT * FROM ux_analytics.raw_events
  WHERE platform = 'web' AND country = 'ML';

  SELECT * FROM ux_analytics.raw_events
  WHERE event_type IN ('click', 'scroll', 'page_view');

  SELECT * FROM ux_analytics.raw_events
  WHERE load_time_ms >= 1000;

  SELECT * FROM ux_analytics.raw_events
  WHERE page_url LIKE '%checkout%';

Trier les résultats :

  SELECT * FROM ux_analytics.raw_events
  ORDER BY timestamp_server DESC
  LIMIT 20;

Regrouper et calculer :

  SELECT event_type, COUNT(*) AS total
  FROM ux_analytics.raw_events
  GROUP BY event_type
  ORDER BY total DESC;

  SELECT platform, AVG(load_time_ms) AS temps_moyen
  FROM ux_analytics.raw_events
  GROUP BY platform;

Filtrer les groupes avec HAVING :

  SELECT user_id, COUNT(*) AS total_events
  FROM ux_analytics.raw_events
  GROUP BY user_id
  HAVING total_events > 10;


6. INSÉRER DES DONNÉES
----------------------

Insérer une ligne (indiquer les colonnes pour éviter les erreurs d'ordre) :

  INSERT INTO ux_analytics.exemple (id, event_type, event_time)
  VALUES (1, 'click', now());

Insérer plusieurs lignes :

  INSERT INTO ux_analytics.exemple (id, event_type, event_time)
  VALUES
      (2, 'scroll', now()),
      (3, 'page_view', now());

Insérer le résultat d'une requête :

  INSERT INTO ux_analytics.exemple (id, event_type, event_time)
  SELECT id, event_type, event_time
  FROM ux_analytics.autre_table;


7. MODIFIER LA STRUCTURE D'UNE TABLE (ALTER TABLE)
-------------------------------------------------

Ajouter une colonne :

  ALTER TABLE ux_analytics.raw_events
  ADD COLUMN IF NOT EXISTS source String DEFAULT '';

Supprimer une colonne :

  ALTER TABLE ux_analytics.raw_events
  DROP COLUMN source;

Renommer une colonne :

  ALTER TABLE ux_analytics.raw_events
  RENAME COLUMN ancien_nom TO nouveau_nom;

Modifier le type d'une colonne (à utiliser avec prudence) :

  ALTER TABLE ux_analytics.raw_events
  MODIFY COLUMN load_time_ms UInt32;

Vérifier ensuite la structure :

  DESCRIBE TABLE ux_analytics.raw_events;


8. SUPPRIMER DES DONNÉES
-----------------------

Vider entièrement une table en conservant sa structure :

  TRUNCATE TABLE ux_analytics.raw_events;

Supprimer certaines lignes :

  ALTER TABLE ux_analytics.raw_events
  DELETE WHERE event_type = 'test';

Supprimer selon une condition de date (adapter le nom et le type de colonne) :

  ALTER TABLE ux_analytics.raw_events
  DELETE WHERE timestamp_server < now() - INTERVAL 30 DAY;

IMPORTANT : dans ClickHouse, DELETE et UPDATE sont généralement des mutations
asynchrones. Elles peuvent prendre du temps et réécrire des parties de données.
Pour des suppressions fréquentes ou massives, réfléchir à la conception de la
table et à la stratégie de conservation des données.

Suivre les mutations :

  SELECT database, table, mutation_id, command, is_done, latest_fail_reason
  FROM system.mutations
  WHERE database = 'ux_analytics'
  ORDER BY create_time DESC;

Supprimer une table entière, structure comprise :

  DROP TABLE ux_analytics.raw_events;

ATTENTION — TRUNCATE et DROP sont destructifs. Vérifier la base, la table et
l'environnement (développement ou production) avant de les exécuter.


9. METTRE À JOUR DES DONNÉES
----------------------------

Exemple de mise à jour :

  ALTER TABLE ux_analytics.raw_events
  UPDATE country = 'ML'
  WHERE user_id = 'u1';

Les mises à jour sont des mutations et peuvent être coûteuses. Elles ne se
comportent pas comme un UPDATE transactionnel classique d'une base OLTP.
À réserver aux cas nécessaires et à tester sur un petit jeu de données.


10. EXPORTER LES RÉSULTATS
--------------------------

Afficher en format lisible :

  SELECT * FROM ux_analytics.raw_events LIMIT 10 FORMAT Pretty;

Obtenir du CSV :

  SELECT * FROM ux_analytics.raw_events FORMAT CSVWithNames;

Obtenir du JSON ligne par ligne :

  SELECT * FROM ux_analytics.raw_events FORMAT JSONEachRow;

Exporter un résultat dans un fichier depuis le conteneur :

  docker compose exec clickhouse clickhouse-client \
    --query "SELECT * FROM ux_analytics.raw_events FORMAT CSVWithNames" \
    > raw_events.csv

Le fichier est créé dans le dossier courant de la machine hôte, car la sortie
standard de la commande Docker est redirigée vers ce fichier.


11. FONCTIONS ET CALCULS COURANTS
---------------------------------

  SELECT COUNT(*) FROM ux_analytics.raw_events;       # nombre de lignes
  SELECT MIN(load_time_ms), MAX(load_time_ms)
  FROM ux_analytics.raw_events;                       # minimum et maximum
  SELECT AVG(load_time_ms) FROM ux_analytics.raw_events; # moyenne
  SELECT uniqExact(user_id) FROM ux_analytics.raw_events; # utilisateurs distincts
  SELECT min(timestamp_server), max(timestamp_server)
  FROM ux_analytics.raw_events;                       # période couverte

Compter les événements par jour (si timestamp_server est de type DateTime) :

  SELECT toDate(timestamp_server) AS jour, COUNT(*) AS total
  FROM ux_analytics.raw_events
  GROUP BY jour
  ORDER BY jour;


12. CONTRÔLES UTILES POUR LE PROJET
----------------------------------

Nombre total d'événements :

  SELECT COUNT(*) FROM ux_analytics.raw_events;

Répartition par type d'événement :

  SELECT event_type, COUNT(*) AS total
  FROM ux_analytics.raw_events
  GROUP BY event_type
  ORDER BY total DESC;

Derniers événements reçus :

  SELECT * FROM ux_analytics.raw_events
  ORDER BY timestamp_server DESC
  LIMIT 20;

Répartition par plateforme et pays :

  SELECT platform, country, COUNT(*) AS total
  FROM ux_analytics.raw_events
  GROUP BY platform, country
  ORDER BY total DESC;

Événements présentant un temps de chargement élevé :

  SELECT event_id, user_id, page_url, load_time_ms, timestamp_server
  FROM ux_analytics.raw_events
  WHERE load_time_ms >= 3000
  ORDER BY timestamp_server DESC
  LIMIT 50;


13. PETIT RAPPEL DE SYNTAXE
---------------------------

  -- Ceci est un commentaire SQL sur une ligne.

  /* Ceci est un commentaire
     SQL sur plusieurs lignes. */

  AND       -- les deux conditions doivent être vraies
  OR        -- au moins une condition doit être vraie
  NOT       -- inverse une condition
  IN        -- valeur appartenant à une liste
  LIKE      -- recherche avec jokers : % représente plusieurs caractères
  IS NULL   -- valeur absente
  IS NOT NULL -- valeur présente


CONSEILS
--------

1. Utiliser DESCRIBE TABLE avant d'écrire une requête sur une table inconnue.
2. Pour les tests, commencer par SELECT avec LIMIT avant UPDATE ou DELETE.
3. Utiliser TRUNCATE pour vider une table sans supprimer sa structure.
4. Utiliser DROP TABLE uniquement lorsqu'il faut supprimer la table elle-même.
5. Préciser les colonnes dans INSERT INTO.
6. Dans les requêtes Docker Compose, exécuter la commande depuis le dossier du
   fichier Compose ou utiliser docker compose -f /chemin/compose.yaml.
7. Les noms de colonnes des exemples doivent correspondre à la structure réelle.
   Vérifier avec : DESCRIBE TABLE ux_analytics.raw_events;

Fin de l'aide-mémoire.