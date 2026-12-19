# 2) si l'essai passe : les deux mois complets

python -m rees46.load_data /home/mary/Downloads/files/dataset/eCommerce/2019-Octobre.csv
python -m rees46.load_data /home/mary/Downloads/files/dataset/eCommerce/2019-Novembre.csv


cp ~/Downloads/config.py ~/Downloads/load_data.py rees46/
cp ~/Downloads/requirements-rees46.txt .
ls -l rees46/ requirements-rees46.txt


cd python
python -m rees46.clean_data data/processed/rees46_2019-10.parquet | tee rapport_clean_2019-10.txt
python -m rees46.clean_data data/processed/rees46_2019-11.parquet | tee rapport_clean_2019-11.txt



cd python
python -m rees46.check_month_boundary \
  data/processed/clean_events_2019-10.parquet \
  data/processed/clean_events_2019-11.parquet | tee rapport_frontiere.txt


# 1) quartiles de prix, une seule fois pour les deux mois
python -m pattern_engine.indicators bounds \
  data/processed/clean_events_2019-10.parquet data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.
  
# 2) résumé des parcours d'octobre
python -m pattern_engine.build_journeys data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml

# 3) indicateurs d'octobre
python -m pattern_engine.indicators report data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml | tee rapport_indicateurs_2019-10.txt


python -m pattern_engine.build_journeys data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml
python -m pattern_engine.indicators report data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml | tee rapport_indicateurs_2019-10.txt


python -m pattern_engine.build_journeys data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.toml
python -m pattern_engine.indicators report data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.toml | tee rapport_indicateurs_2019-11.txt


python -m pattern_engine.run_detection data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml --rules pattern_engine/rules.toml

python -m pattern_engine.show_examples \
  data/processed/pattern_matches_clean_events_2019-10.parquet \
  data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml --per-pattern 3 | tee exemples_2019-10.txt



python -m pattern_engine.run_detection data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.toml --rules pattern_engine/rules.toml

python -m pattern_engine.show_examples \
  data/processed/pattern_matches_clean_events_2019-11.parquet \
  data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.toml --per-pattern 3 | tee exemples_2019-11.txt



python -m pattern_engine.evaluate data/processed/clean_events_2019-10.parquet \
  --profile pattern_engine/profiles/rees46.toml | tee evaluation_2019-10.txt
python -m pattern_engine.evaluate data/processed/clean_events_2019-11.parquet \
  --profile pattern_engine/profiles/rees46.toml | tee evaluation_2019-11.txt



python -m rees46.sample_events data/processed/clean_events_2019-10.parquet --percent 2

python -m pattern_engine.run_detection data/processed/clean_events_2019-10_sample2pct.parquet \
  --profile pattern_engine/profiles/rees46.toml 2>&1 | tee reference_python_sample2pct.txt

python -m rees46.producer_rees46_events data/processed/clean_events_2019-10_sample2pct.parquet --dry-run


docker exec -i <conteneur_clickhouse> clickhouse-client --multiquery < clickhouse/sql/rees46_schema.sql
python -m rees46.producer_rees46_events data/processed/clean_events_2019-10_sample2pct.parquet --create-topic
docker exec -i <conteneur_clickhouse> clickhouse-client --multiquery < clickhouse/sql/rees46_checks.sql

