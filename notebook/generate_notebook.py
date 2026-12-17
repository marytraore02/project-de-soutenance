"""Generate the e-commerce exploration notebook with nbformat (valid JSON)."""
from pathlib import Path
import nbformat as nbf

PATH = "dataset/eCommerce/2019-Octobre.csv"

nb = nbf.v4.new_notebook()
nb.metadata["kernelspec"] = {
    "display_name": "Python 3",
    "language": "python",
    "name": "python3",
}
nb.metadata["language_info"] = {"name": "python", "version": "3.12.0"}

cells = []

cells.append(nbf.v4.new_markdown_cell(
    "# Analyse exploratoire du dataset eCommerce — 2019-Octobre\n\n"
    "**⚠️ Attention : le fichier est très lourd** (~5,3 Go, ~42,4 M de lignes).  \n"
    "Ce notebook ne charge **jamais** le fichier en entier : il lit un **échantillon** "
    "(premières lignes via `nrows`) et, en option, montre comment itérer par **chunks** "
    "(`chunksize`) pour agréger le fichier complet sans le mettre en RAM.\n\n"
    "**Fichier source** : `dataset/eCommerce/2019-Octobre.csv`  \n"
    "**Environnement recommandé** : Python 3.10+, pandas ≥ 2.0, matplotlib, seaborn.\n"
    "Dans ce repo, le venv `python/venv/` a déjà pandas 3.1.1 ; installez matplotlib/seaborn si besoin :\n"
    "```bash\n"
    "python/venv/bin/pip install matplotlib seaborn\n"
    "```"
))

cells.append(nbf.v4.new_code_cell(
    "import pandas as pd\n"
    "import numpy as np\n"
    "import matplotlib.pyplot as plt\n"
    "import seaborn as sns\n"
    "import warnings\n"
    "warnings.filterwarnings('ignore')\n"
    "%matplotlib inline\n"
    "\n"
    "print(\"pandas version:\", pd.__version__)"
))

cells.append(nbf.v4.new_code_cell(
    f'PATH = "{PATH}"\n'
    "\n"
    "# Aperçu ultra-rapide : 5 premières lignes seulement\n"
    "df_head = pd.read_csv(PATH, nrows=5)\n"
    "print(\"Colonnes :\", list(df_head.columns))\n"
    "df_head"
))

cells.append(nbf.v4.new_code_cell(
    "# Échantillon plus gros (50 000 lignes) avec dtypes optimisés et parsing de date\n"
    "df_sample = pd.read_csv(\n"
    "    PATH,\n"
    "    nrows=50_000,\n"
    "    usecols=[\"event_time\", \"event_type\", \"product_id\", \"category_id\",\n"
    "              \"category_code\", \"brand\", \"price\", \"user_id\", \"user_session\"],\n"
    "    parse_dates=[\"event_time\"],\n"
    "    dtype={\n"
    "        \"event_type\": \"category\",\n"
    "        \"product_id\": \"int64\",\n"
    "        \"category_id\": \"int64\",\n"
    "        \"category_code\": \"string\",\n"
    "        \"brand\": \"string\",\n"
    "        \"price\": \"float64\",\n"
    "        \"user_id\": \"int64\",\n"
    "        \"user_session\": \"string\"\n"
    "    },\n"
    "    low_memory=False\n"
    ")\n"
    "print(\"Shape échantillon :\", df_sample.shape)\n"
    "print(\"\\nDtypes :\")\n"
    "print(df_sample.dtypes)\n"
    "df_sample.head()"
))

cells.append(nbf.v4.new_code_cell(
    "# Statistiques de base sur l'échantillon\n"
    "print(\"Shape :\", df_sample.shape)\n"
    "print(\"\\nValeurs manquantes :\")\n"
    "print(df_sample.isna().sum())\n"
    "\n"
    "print(\"\\nNombre de valeurs uniques par colonne :\")\n"
    "for col in df_sample.columns:\n"
    "    print(f\"  {col:>15} : {df_sample[col].nunique():>10,}\")\n"
    "\n"
    "print(\"\\nTop 10 event_type :\")\n"
    "print(df_sample[\"event_type\"].value_counts().head(10))\n"
    "\n"
    "print(\"\\nTop 10 brand :\")\n"
    "print(df_sample[\"brand\"].value_counts().head(10))\n"
    "\n"
    "print(\"\\nTop 10 category_code :\")\n"
    "print(df_sample[\"category_code\"].value_counts().head(10))"
))

cells.append(nbf.v4.new_code_cell(
    "# 1) Distribution des event_type\n"
    "fig, ax = plt.subplots(figsize=(8, 4))\n"
    "sns.countplot(data=df_sample, x=\"event_type\",\n"
    "              order=df_sample[\"event_type\"].value_counts().index, ax=ax)\n"
    "ax.set_title(\"Distribution des event_type (échantillon 50k lignes)\")\n"
    "ax.set_xlabel(\"Event type\")\n"
    "ax.set_ylabel(\"Nombre d'événements\")\n"
    "plt.tight_layout()\n"
    "plt.show()\n"
    "\n"
    "# 2) Top 15 brands\n"
    "top_brands = df_sample[\"brand\"].value_counts().head(15)\n"
    "fig, ax = plt.subplots(figsize=(8, 5))\n"
    "top_brands.sort_values().plot(kind=\"barh\", ax=ax)\n"
    "ax.set_title(\"Top 15 des brands (échantillon)\")\n"
    "ax.set_xlabel(\"Nombre d'événements\")\n"
    "plt.tight_layout()\n"
    "plt.show()\n"
    "\n"
    "# 3) Top 15 category_code\n"
    "top_cat = df_sample[\"category_code\"].value_counts().head(15)\n"
    "fig, ax = plt.subplots(figsize=(8, 5))\n"
    "top_cat.sort_values().plot(kind=\"barh\", ax=ax)\n"
    "ax.set_title(\"Top 15 des category_code (échantillon)\")\n"
    "ax.set_xlabel(\"Nombre d'événements\")\n"
    "plt.tight_layout()\n"
    "plt.show()\n"
    "\n"
    "# 4) Distribution des prix (histogramme, suppression des NaN)\n"
    "fig, ax = plt.subplots(figsize=(8, 4))\n"
    "df_sample[\"price\"].dropna().plot(kind=\"hist\", bins=50, ax=ax, edgecolor=\"black\")\n"
    "ax.set_title(\"Distribution des prix (échantillon)\")\n"
    "ax.set_xlabel(\"Prix\")\n"
    "ax.set_ylabel(\"Fréquence\")\n"
    "plt.tight_layout()\n"
    "plt.show()"
))

cells.append(nbf.v4.new_markdown_cell(
    "---\n"
    "## 🔄 Lecture complète par chunks (optionnel)\n\n"
    "Pour calculer des agrégats sur **tout le fichier** sans le charger en mémoire, "
    "on itère sur des chunks.\n"
    "Exemple : compter le nombre total de lignes et la distribution exacte des `event_type` sur les 42,4 M lignes."
))

cells.append(nbf.v4.new_code_cell(
    "# Exemple : itérer sur les chunks et agréger\n"
    "total_rows = 0\n"
    "event_counts = {}\n"
    "brand_counts = {}\n"
    "CHUNK_SIZE = 100_000  # lignes par chunk (~quelques Mo en RAM)\n"
    "\n"
    "for i, chunk in enumerate(pd.read_csv(PATH, usecols=[\"event_type\", \"brand\"], chunksize=CHUNK_SIZE)):\n"
    "    total_rows += len(chunk)\n"
    "    for t, c in chunk[\"event_type\"].value_counts().items():\n"
    "        event_counts[t] = event_counts.get(t, 0) + c\n"
    "    for b, c in chunk[\"brand\"].value_counts().items():\n"
    "        brand_counts[b] = brand_counts.get(b, 0) + c\n"
    "\n"
    "    if (i + 1) % 50 == 0:\n"
    "        print(f\"  Traité {total_rows:,} lignes...\")\n"
    "\n"
    "print(f\"\\n✅ Total lignes : {total_rows:,}\")\n"
    "print(f\"\\nEvent_type exacts sur tout le fichier :\")\n"
    "for t, c in sorted(event_counts.items(), key=lambda x: -x[1]):\n"
    "    print(f\"  {t:<10} : {c:>12,}\")\n"
    "\n"
    "print(f\"\\nTop 10 brands exacts :\")\n"
    "for b, c in sorted(brand_counts.items(), key=lambda x: -x[1])[:10]:\n"
    "    print(f\"  {b:<20} : {c:>12,}\")"
))

cells.append(nbf.v4.new_markdown_cell(
    "---\n"
    "## 📤 Export CSV (20 premières lignes)\n\n"
    "Pour exporter les 20 premières lignes du fichier en CSV, **sans charger tout le fichier** "
    "(il utilise `nrows=20`). Le résultat est écrit dans `export_20_lignes.csv` à la racine du projet."
))

cells.append(nbf.v4.new_code_cell(
    "# Exporter les 20 premières lignes du fichier en CSV (sans tout charger)\n"
    "df_export = pd.read_csv(\n"
    "    PATH,\n"
    "    nrows=20,\n"
    "    usecols=[\"event_time\", \"event_type\", \"product_id\", \"category_id\",\n"
    "              \"category_code\", \"brand\", \"price\", \"user_id\", \"user_session\"],\n"
    "    dtype={\n"
    "        \"event_type\": \"category\",\n"
    "        \"product_id\": \"int64\",\n"
    "        \"category_id\": \"int64\",\n"
    "        \"category_code\": \"string\",\n"
    "        \"brand\": \"string\",\n"
    "        \"price\": \"float64\",\n"
    "        \"user_id\": \"int64\",\n"
    "        \"user_session\": \"string\"\n"
    "    },\n"
    "    low_memory=False\n"
    ")\n"
    "df_export.to_csv(\"export_20_lignes.csv\", index=False)\n"
    "print(\"✅ Exporté 20 lignes vers export_20_lignes.csv\")\n"
    "df_export.head()"
))

nb.cells = cells
Path("notebook/explore_ecommerce_2019_octobre.ipynb").write_text(nbf.writes(nb), encoding="utf-8")
print("Notebook généré : notebook/explore_ecommerce_2019_octobre.ipynb")