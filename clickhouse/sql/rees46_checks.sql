-- Contrôles après ingestion. Lecture seule. NON exécuté dans l'environnement de génération.
--   docker exec -i <conteneur> clickhouse-client --multiquery < clickhouse/sql/rees46_checks.sql

-- 1. Totaux : à comparer ligne à ligne au bilan « À envoyer » affiché par le producteur
--    (lignes, sessions, somme de source_row, première et dernière date).
SELECT
    count()                    AS rows,
    uniqExact(user_session)    AS sessions,
    sum(source_row)            AS sum_source_row,
    min(event_time)            AS first_event,
    max(event_time)            AS last_event
FROM rees46.events;

-- 2. Répartition par type d'événement : à comparer à la ligne « Par type » du producteur.
SELECT event_type, count() AS events FROM rees46.events GROUP BY event_type ORDER BY event_type;

-- 3. Doublons d'envoi : 0 attendu (> 0 = le producteur a été lancé deux fois sur le même topic).
SELECT count() - uniqExact(source_row) AS duplicate_events FROM rees46.events;

-- 4. Ordre d'arrivée dans une session (échantillon) : events conserve l'ordre du fichier grâce à source_row.
SELECT user_session, count() AS n, min(source_row) AS first_row, max(source_row) AS last_row
FROM rees46.events GROUP BY user_session ORDER BY n DESC LIMIT 5;

-- 5. Détections écrites par le job Flink, par run : à comparer à la synthèse de run_detection (cible exacte).
--    Chaque lancement du job porte un run_id ; un run interrompu ou refait donne un autre run_id (jamais mélanger deux runs).
SELECT
    run_id,
    pattern_id,
    count()                         AS matches,
    uniqExact(user_session)         AS cases,
    uniqExact(product_id)           AS items,
    countIf(event_count >= 2)       AS at_least_2,
    countIf(event_count >= 3)       AS at_least_3,
    countIf(event_count >= 4)       AS at_least_4
FROM rees46.pattern_matches
GROUP BY run_id, pattern_id
ORDER BY run_id, pattern_id;

-- 6. OPTIONNEL, à lancer SEUL (clickhouse-client --port 9002 -q "...") : état des consommateurs Kafka.
--    Les colonnes varient selon la version de ClickHouse ; ici, version 25.6. Un compteur d'exceptions à 0 = tout va bien.
-- SELECT database, `table`, consumer_id, num_messages_read, last_poll_time, length(`exceptions.text`) AS exceptions
-- FROM system.kafka_consumers WHERE database = 'rees46';
