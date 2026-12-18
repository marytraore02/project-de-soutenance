"""Moteur générique de détection de motifs comportementaux.

Les motifs sont INSPIRÉS de Shah (2008) : ce sont des signaux indirects, jamais des
frictions confirmées. Le moteur ne connaît aucun jeu de données : il lit un PROFIL
(colonnes et actions du jeu) et un CATALOGUE DE RÈGLES (rules.toml), tous deux en TOML.

Chaîne : DataFrame d'événements -> build_events (normalisation, tri déterministe)
         -> detect_all (une fonction par type de règle) -> DataFrame de détections.

Conventions (valables pour tous les types de règles) :
- Les événements sont triés par (horodatage, rang de départage du profil, source_row).
- Une clé ["case", "item"] est un couple (session, produit) ; ["case"] une session entière.
- Chaque détection garde la première et la dernière ligne source (first/last_source_row) :
  les événements sources sont ceux de la même clé dont source_row est dans cet intervalle
  (voir source_events).
"""
import tomllib

import numpy as np
import pandas as pd

REQUIRED_ROLES = ["timestamp", "action", "case", "item"]
USED_ROLES = REQUIRED_ROLES + ["category", "price", "source_row"]   # les autres rôles du profil sont ignorés
RULE_FIELDS = {   # paramètres obligatoires de chaque type de règle
    "repetition": ["action"],
    "cancellation": ["action", "cancelled_by"],
    "oscillation": ["sequence"],
    "no_outcome": ["action", "outcome"],
    "item_return": ["action"],
}
MATCH_COLUMNS = [
    "pattern_id", "pattern_type", "case_id", "item_id", "first_event_time", "last_event_time",
    "event_sequence", "event_count", "time_difference_s", "threshold_used", "category_id", "price",
    "until_observed", "first_source_row", "last_source_row",
]


def load_toml(path):
    with open(path, "rb") as handle:
        return tomllib.load(handle)


def check_config(profile, rules):
    """Vérifie la cohérence du profil et des règles ; lève ValueError avec la liste des problèmes."""
    errors = []
    columns, actions = profile.get("columns", {}), profile.get("actions", {})
    errors += [f"profil : rôle de colonne manquant : {role}" for role in REQUIRED_ROLES if role not in columns]
    if not actions:
        errors.append("profil : aucune action logique déclarée")
    tie_break = profile.get("ordering", {}).get("tie_break", list(actions))
    if sorted(tie_break) != sorted(actions):
        errors.append("profil : ordering.tie_break doit lister exactement les actions logiques")
    seen = set()
    for rule in rules:
        name = rule.get("id", "<sans id>")
        if name in seen:
            errors.append(f"règle {name} : identifiant en double")
        seen.add(name)
        if rule.get("type") not in RULE_FIELDS:
            errors.append(f"règle {name} : type inconnu {rule.get('type')!r} (types : {sorted(RULE_FIELDS)})")
            continue
        errors += [f"règle {name} : paramètre manquant : {field}" for field in RULE_FIELDS[rule["type"]] + ["key"]
                   if field not in rule]
        used = [rule.get(field) for field in ("action", "until", "cancelled_by", "outcome")] + list(rule.get("sequence", []))
        errors += [f"règle {name} : action inconnue du profil : {action}" for action in used if action and action not in actions]
        key = rule.get("key")
        if key not in (["case"], ["case", "item"]):
            errors.append(f"règle {name} : key doit valoir [\"case\"] ou [\"case\", \"item\"]")
        if rule["type"] == "item_return" and key != ["case"]:
            errors.append(f"règle {name} : item_return exige key = [\"case\"]")
        if rule["type"] == "cancellation" and rule.get("action") == rule.get("cancelled_by"):
            errors.append(f"règle {name} : action et cancelled_by doivent différer")
        sequence = rule.get("sequence", [])
        if rule["type"] == "oscillation" and not (len(sequence) == 3 and sequence[0] == sequence[2] != sequence[1]):
            errors.append(f"règle {name} : sequence doit avoir la forme [A, B, A] avec A différent de B")
    if errors:
        raise ValueError("\n".join(errors))


# --------------------------------------------------------------------------
# Normalisation des événements
# --------------------------------------------------------------------------
def read_events(path, profile):
    """Lit les colonnes utiles d'un Parquet ou d'un CSV."""
    wanted = [column for role, column in profile["columns"].items() if role in USED_ROLES]
    if str(path).endswith((".csv", ".csv.gz")):
        return pd.read_csv(path, usecols=wanted)
    return pd.read_parquet(path, columns=wanted)


def _is_sorted(ts, rank, row):
    if len(ts) < 2:
        return True
    dt, dr, dw = np.diff(ts), np.diff(rank.astype("int16")), np.diff(row)
    return bool(np.all((dt > 0) | ((dt == 0) & ((dr > 0) | ((dr == 0) & (dw > 0))))))


def build_events(df, profile):
    """Convertit un DataFrame brut en tableaux numpy triés. Retourne (events, infos)."""
    columns, actions = profile["columns"], profile["actions"]
    names = list(actions)
    missing = [column for role, column in columns.items() if role in USED_ROLES and column not in df.columns]
    if missing:
        raise ValueError(f"colonnes absentes du jeu d'événements : {missing}")

    # action du jeu -> code de l'action logique (-1 si l'action n'est pas déclarée dans le profil)
    value_to_code = {actions[name]: code for code, name in enumerate(names)}
    raw_codes, uniques = pd.factorize(df[columns["action"]])
    lookup = np.array([value_to_code.get(value, -1) for value in uniques], dtype="int16")
    act = np.where(raw_codes >= 0, lookup[raw_codes] if len(lookup) else raw_codes, -1).astype("int16")
    counts = np.bincount(raw_codes[raw_codes >= 0], minlength=len(uniques))
    ignored_actions = {str(value): int(counts[i]) for i, value in enumerate(uniques) if lookup[i] == -1 and counts[i]}

    case, case_values = pd.factorize(df[columns["case"]])
    item, item_values = pd.factorize(df[columns["item"]])
    stamps = pd.to_datetime(df[columns["timestamp"]], utc=True).dt.tz_convert(None)
    ts_valid = stamps.notna().to_numpy()
    ts = stamps.to_numpy(dtype="datetime64[ms]").astype("int64")
    row = df[columns["source_row"]].to_numpy("int64") if "source_row" in columns else np.arange(len(df), dtype="int64")
    category = df[columns["category"]].to_numpy() if "category" in columns else None
    price = df[columns["price"]].to_numpy("float64") if "price" in columns else None

    keep = (act >= 0) & (case >= 0) & (item >= 0) & ts_valid
    infos = {"rows_in": len(df), "rows_used": int(keep.sum()), "ignored_actions": ignored_actions,
             "rows_without_case_item_or_time": int(((act >= 0) & ~((case >= 0) & (item >= 0) & ts_valid)).sum())}
    act, case, item, ts, row = act[keep], case[keep], item[keep], ts[keep], row[keep]
    category = None if category is None else category[keep]
    price = None if price is None else price[keep]

    tie_break = profile.get("ordering", {}).get("tie_break", names)
    rank = np.array([tie_break.index(name) for name in names], dtype="int8")[act] if len(act) else act.astype("int8")
    if not _is_sorted(ts, rank, row):
        order = np.lexsort((row, rank, ts))
        act, case, item, ts, row = act[order], case[order], item[order], ts[order], row[order]
        category = None if category is None else category[order]
        price = None if price is None else price[order]

    events = {"n": len(act), "names": names, "act": act, "case": case, "item": item, "ts": ts, "row": row,
              "category": category, "price": price,
              "case_values": case_values.to_numpy(), "item_values": item_values.to_numpy()}
    return events, infos


# --------------------------------------------------------------------------
# Détecteurs : chacun retourne les positions (dans le tableau trié) du premier et du dernier événement
# --------------------------------------------------------------------------
def _key(ev, roles):
    return ev["case"] if roles == ["case"] else ev["case"] * len(ev["item_values"]) + ev["item"]


def _code(ev, action):
    return ev["names"].index(action)


def _as_list(value, default):
    return [value] if isinstance(value, (int, float)) else list(value if value is not None else default)


def make_matches(ev, rule, first_pos, last_pos, event_count, sequence, threshold, until_observed=None):
    first_pos, last_pos = np.asarray(first_pos, dtype="int64"), np.asarray(last_pos, dtype="int64")
    item_level = "item" in rule["key"]
    return pd.DataFrame({
        "pattern_id": rule["id"], "pattern_type": rule["type"],
        "case_id": ev["case_values"][ev["case"][first_pos]],
        "item_id": ev["item_values"][ev["item"][first_pos]] if item_level else None,
        "first_event_time": pd.to_datetime(ev["ts"][first_pos], unit="ms", utc=True),
        "last_event_time": pd.to_datetime(ev["ts"][last_pos], unit="ms", utc=True),
        "event_sequence": sequence, "event_count": np.asarray(event_count, dtype="int64"),
        "time_difference_s": (ev["ts"][last_pos] - ev["ts"][first_pos]) / 1000.0,
        "threshold_used": threshold,
        "category_id": None if ev["category"] is None else ev["category"][first_pos],
        "price": None if ev["price"] is None else ev["price"][first_pos],
        "until_observed": until_observed,
        "first_source_row": ev["row"][first_pos], "last_source_row": ev["row"][last_pos],
    }, columns=MATCH_COLUMNS)


def detect_repetition(ev, rule):
    """Action X répétée sur une clé, avant la première occurrence de rule['until'] s'il est donné."""
    key, pos = _key(ev, rule["key"]), np.arange(ev["n"])
    is_x = ev["act"] == _code(ev, rule["action"])
    pos_x, key_x = pos[is_x], key[is_x]
    first_until = None
    if rule.get("until"):
        is_u = ev["act"] == _code(ev, rule["until"])
        first_until = pd.Series(pos[is_u]).groupby(key[is_u]).min()
        limit = pd.Series(key_x).map(first_until).fillna(np.inf).to_numpy()
        before = pos_x < limit
        pos_x, key_x = pos_x[before], key_x[before]
    grouped = pd.Series(pos_x).groupby(key_x)
    first, last, count = grouped.min(), grouped.max(), grouped.size()
    threshold = min(_as_list(rule.get("min_count"), [2]))
    keep = (count >= threshold).to_numpy()
    until_observed = None if first_until is None else first.index[keep].isin(first_until.index)
    sequence = f"{rule['action']}x" + count.to_numpy()[keep].astype(str)
    return make_matches(ev, rule, first.to_numpy()[keep], last.to_numpy()[keep], count.to_numpy()[keep],
                        sequence, threshold, until_observed)


def _grouped_subsequence(ev, rule, codes):
    """Positions, clés et actions des événements dont l'action est dans `codes`, regroupés par clé (ordre chronologique conservé)."""
    key, pos = _key(ev, rule["key"]), np.arange(ev["n"])
    selected = np.isin(ev["act"], codes)
    order = np.argsort(key[selected], kind="stable")
    return pos[selected][order], key[selected][order], ev["act"][selected][order]


def detect_cancellation(ev, rule):
    """Action A immédiatement suivie de l'action d'annulation C, parmi les événements A/C de la même clé."""
    a, c = _code(ev, rule["action"]), _code(ev, rule["cancelled_by"])
    pos, key, act = _grouped_subsequence(ev, rule, [a, c])
    pair = (act[1:] == c) & (act[:-1] == a) & (key[1:] == key[:-1])
    first_pos, last_pos = pos[:-1][pair], pos[1:][pair]
    if rule.get("max_delay_s") is not None:
        within = (ev["ts"][last_pos] - ev["ts"][first_pos]) <= rule["max_delay_s"] * 1000
        first_pos, last_pos = first_pos[within], last_pos[within]
    order = np.argsort(first_pos, kind="stable")
    first_pos, last_pos = first_pos[order], last_pos[order]
    return make_matches(ev, rule, first_pos, last_pos, np.full(len(first_pos), 2),
                        f"{rule['action']}>{rule['cancelled_by']}", None)


def detect_oscillation(ev, rule):
    """Alternance [A, B, A] sur une clé. Une suite A B A B A forme UNE détection (event_count = 2 x alternances + 1).
    Les autres actions de la même clé ne rompent pas l'alternance."""
    x, y = _code(ev, rule["sequence"][0]), _code(ev, rule["sequence"][1])
    pos, key, act = _grouped_subsequence(ev, rule, [x, y])
    start = (act[:-2] == x) & (act[1:-1] == y) & (act[2:] == x) & (key[:-2] == key[2:])
    idx = np.flatnonzero(start)
    if len(idx) == 0:
        return make_matches(ev, rule, [], [], [], "", None)
    new_run = np.r_[True, np.diff(idx) != 2]
    repeats = np.bincount(np.cumsum(new_run) - 1)
    first_pos, last_pos = pos[idx[new_run]], pos[idx[np.r_[new_run[1:], True]] + 2]
    min_repeats = rule.get("min_repeats", 1)
    keep = repeats >= min_repeats
    sequence = ">".join(rule["sequence"]) + " x" + repeats[keep].astype(str)
    return make_matches(ev, rule, first_pos[keep], last_pos[keep], 2 * repeats[keep] + 1, sequence, min_repeats)


def detect_no_outcome(ev, rule):
    """Clé avec au moins une action A et aucun résultat O après la PREMIÈRE action A."""
    key, pos = _key(ev, rule["key"]), np.arange(ev["n"])
    is_a, is_o = ev["act"] == _code(ev, rule["action"]), ev["act"] == _code(ev, rule["outcome"])
    grouped = pd.Series(pos[is_a]).groupby(key[is_a])
    first, last, count = grouped.min(), grouped.max(), grouped.size()
    last_outcome = pd.Series(pos[is_o]).groupby(key[is_o]).max().reindex(first.index)
    match = (last_outcome.isna() | (last_outcome < first)).to_numpy()
    return make_matches(ev, rule, first.to_numpy()[match], last.to_numpy()[match], count.to_numpy()[match],
                        f"{rule['action']}-without-{rule['outcome']}", None)


def detect_item_return(ev, rule):
    """Dans un cas : retour vers un élément déjà vu, après un autre élément (A B A, A B C A...). Une ligne par cas."""
    pos_x = np.flatnonzero(ev["act"] == _code(ev, rule["action"]))
    order = np.argsort(ev["case"][pos_x], kind="stable")
    pos_x = pos_x[order]
    case, item = ev["case"][pos_x], ev["item"][pos_x]
    previous_differs = np.r_[False, (item[1:] != item[:-1]) & (case[1:] == case[:-1])]
    pair = case * len(ev["item_values"]) + item
    seen_before = pd.Series(pair).groupby(pair).cumcount().to_numpy() > 0
    returns = seen_before & previous_differs
    grouped = pd.Series(pos_x[returns]).groupby(case[returns])
    first, last, count = grouped.min(), grouped.max(), grouped.size()
    min_returns = rule.get("min_returns", 1)
    keep = (count >= min_returns).to_numpy()
    return make_matches(ev, rule, first.to_numpy()[keep], last.to_numpy()[keep], count.to_numpy()[keep],
                        "item-returns x" + count.to_numpy()[keep].astype(str), min_returns)


DETECTORS = {"repetition": detect_repetition, "cancellation": detect_cancellation, "oscillation": detect_oscillation,
             "no_outcome": detect_no_outcome, "item_return": detect_item_return}


def detect_all(ev, rules):
    frames = [DETECTORS[rule["type"]](ev, rule) for rule in rules] if ev["n"] else []
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=MATCH_COLUMNS)


def source_events(df, profile, match):
    """Événements sources d'une détection (ligne de detect_all) : même clé, source_row entre première et dernière ligne."""
    columns = profile["columns"]
    in_range = df[columns["source_row"]].between(match["first_source_row"], match["last_source_row"])
    same = df[columns["case"]] == match["case_id"]
    if match["item_id"] is not None and not pd.isna(match["item_id"]):
        same &= df[columns["item"]] == match["item_id"]
    return df[in_range & same]


def summarize(matches, rules):
    """Synthèse par règle ; pour les répétitions, effectifs à chaque seuil (analyse de sensibilité)."""
    summary = []
    for rule in rules:
        subset = matches[matches["pattern_id"] == rule["id"]]
        line = {"pattern_id": rule["id"], "pattern_type": rule["type"], "matches": len(subset),
                "cases": int(subset["case_id"].nunique()), "items": int(subset["item_id"].nunique()),
                "median_time_difference_s": None if subset.empty else float(subset["time_difference_s"].median()),
                "p90_time_difference_s": None if subset.empty else float(subset["time_difference_s"].quantile(0.9))}
        if rule["type"] == "repetition":
            line["by_threshold"] = {}
            for threshold in sorted(set(_as_list(rule.get("min_count"), [2]))):
                above = subset[subset["event_count"] >= threshold]
                line["by_threshold"][threshold] = {"matches": len(above),
                    "with_until": int(above["until_observed"].fillna(False).astype(bool).sum()),
                    "without_until": int((~above["until_observed"].fillna(False).astype(bool)).sum())}
        summary.append(line)
    return summary
