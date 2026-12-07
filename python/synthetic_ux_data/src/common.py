"""Utilitaires communs : RNG déterministes, identifiants pseudonymisés, horodatages UTC."""
from __future__ import annotations

import hashlib
import random
import re
import time
import uuid
from datetime import datetime, timezone


# --------------------------------------------------------------------------- RNG
def derive_seed(seed: int, namespace: str, index: int = 0) -> int:
    """Graine entière stable (indépendante de PYTHONHASHSEED) dérivée de (seed, espace, index)."""
    digest = hashlib.blake2b(f"{seed}|{namespace}|{index}".encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big")


def derive_rng(seed: int, namespace: str, index: int = 0) -> random.Random:
    return random.Random(derive_seed(seed, namespace, index))


def hex_id(rng: random.Random, prefix: str = "", n: int = 16) -> str:
    return f"{prefix}{rng.getrandbits(4 * n):0{n}x}"


def uuid4(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def wchoice_map(rng: random.Random, mapping: dict):
    keys = list(mapping)
    return rng.choices(keys, weights=[mapping[k] for k in keys], k=1)[0]


# --------------------------------------------------------------------------- temps
_SEC_CACHE: dict[int, str] = {}
_ISO_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\.(\d{3})Z$")


def iso_ms(ms: int) -> str:
    """Epoch en millisecondes -> 'YYYY-MM-DDTHH:MM:SS.mmmZ' (UTC)."""
    s, r = divmod(ms, 1000)
    base = _SEC_CACHE.get(s)
    if base is None:
        if len(_SEC_CACHE) > 20000:
            _SEC_CACHE.clear()
        base = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(s))
        _SEC_CACHE[s] = base
    return f"{base}.{r:03d}Z"


def parse_iso_ms(text: str) -> int:
    """Inverse de iso_ms ; lève ValueError si le format ou la date est invalide."""
    m = _ISO_RE.match(text)
    if not m:
        raise ValueError(f"format horodatage invalide: {text!r}")
    y, mo, d, h, mi, s, ms = (int(g) for g in m.groups())
    dt = datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)  # ValueError si date impossible
    return int(dt.timestamp()) * 1000 + ms


def date_to_ms(date_str: str, end_of_day: bool = False) -> int:
    dt = datetime.strptime(str(date_str), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    ms = int(dt.timestamp()) * 1000
    return ms + 86_400_000 if end_of_day else ms
