"""Chargement, surcharge et validation de la configuration."""
from __future__ import annotations

import copy
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "generation_config.yaml"


# Tables de poids / lois discrètes : un fichier utilisateur les REMPLACE entièrement (une fusion avec les défauts
# donnerait un mélange inattendu). Pour un ajustement partiel, utiliser --set scenario_mix.S1_NORMAL=0.6.
REPLACE_KEYS = {"scenario_mix", "platform_mix", "country_mix", "p_back_navigation", "p_quantity", "search_failures", "filter_steps",
                "atc_failures", "form_errors", "payment_failures", "slow_stage", "slow_variant", "shipping_mix", "payment_mix"}


def deep_merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in over.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict) and k not in REPLACE_KEYS:
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def set_dotted(cfg: dict, dotted: str, value) -> None:
    keys = dotted.split(".")
    node = cfg
    for k in keys[:-1]:
        node = node.setdefault(k, {})
    node[keys[-1]] = value


def parse_override(text: str):
    if "=" not in text:
        raise ValueError(f"surcharge invalide (attendu clé=valeur): {text!r}")
    key, raw = text.split("=", 1)
    return key.strip(), yaml.safe_load(raw)


def load_config(path=None, overrides=None) -> dict:
    """Config par défaut (fichier du projet) <- fichier utilisateur <- surcharges {chemin.pointé: valeur}."""
    with open(DEFAULT_CONFIG_PATH, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    if path and Path(path).resolve() != DEFAULT_CONFIG_PATH.resolve():
        with open(path, encoding="utf-8") as fh:
            cfg = deep_merge(cfg, yaml.safe_load(fh) or {})
    for k, v in (overrides or {}).items():
        set_dotted(cfg, k, v)
    return validate_config(cfg)


def validate_config(cfg: dict) -> dict:
    from .scenarios import SCENARIO_IDS
    from .common import date_to_ms

    if int(cfg["n_sessions"]) <= 0:
        raise ValueError("n_sessions doit être > 0")
    mix = cfg["scenario_mix"]
    unknown = set(mix) - set(SCENARIO_IDS)
    if unknown:
        raise ValueError(f"scénarios inconnus dans scenario_mix: {sorted(unknown)}")
    mix_full = {sid: float(mix.get(sid, 0.0)) for sid in SCENARIO_IDS}
    if any(v < 0 for v in mix_full.values()) or sum(mix_full.values()) <= 0:
        raise ValueError("scenario_mix: poids négatifs ou somme nulle")
    total = sum(mix_full.values())
    cfg["scenario_mix_normalized"] = {k: v / total for k, v in mix_full.items()}
    if date_to_ms(cfg["period"]["start"]) > date_to_ms(cfg["period"]["end"]):
        raise ValueError("period.start doit être <= period.end")
    for sid, p in cfg["behavior"]["recovery_rate"].items():
        if not 0 <= p <= 1:
            raise ValueError(f"recovery_rate[{sid}] hors [0,1]")
    if len(cfg["arrivals"]["hourly_weights"]) != 24 or len(cfg["arrivals"]["weekday_weights"]) != 7:
        raise ValueError("arrivals: 24 poids horaires et 7 poids hebdomadaires attendus")
    return cfg


def resolve_output_dir(cfg: dict, cli_dir: str | None = None) -> Path:
    if cli_dir:
        return Path(cli_dir).resolve()
    p = Path(cfg["output"]["dir"])
    return p if p.is_absolute() else (PROJECT_ROOT / p)
