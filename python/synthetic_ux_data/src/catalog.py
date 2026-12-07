"""Catalogue produit fictif (XOF) et moteur de recherche déterministe.

Le moteur calcule de vrais comptes de résultats (requête, filtres, tri) : le
`results_count` d'un événement est donc cohérent avec le catalogue publié.
Marques entièrement fictives. Aucun produit réel.
"""
from __future__ import annotations

import csv
import re
import unicodedata
from dataclasses import dataclass
from itertools import product as iproduct
from pathlib import Path

from .common import derive_rng

PER_PAGE = 20
STOPWORDS = {"de", "du", "des", "la", "le", "les", "en", "et", "un", "une", "a", "au", "aux", "pour", "avec", "sans", "sur", "l", "d"}
COLORS = ["noir", "blanc", "bleu", "rouge", "vert", "gris", "marron", "jaune"]
BRANDS = ["Kora", "Sahelia", "Dimbaya", "Tanoé", "Lumina", "Zawadi", "Akwaba", "Sankofa", "Mansa", "Djoliba", "Yélé", "Bolo", "Kalan", "Sira"]
OUT_OF_CATALOG_TERMS = ["playstation", "drone", "trottinette électrique", "moto", "voiture", "groupe électrogène", "machine à coudre",
                        "imprimante 3d", "tracteur", "bijoux en or", "appareil photo reflex", "télévision 55 pouces", "console de jeux", "vélo"]


def normalize(text: str) -> str:
    t = unicodedata.normalize("NFKD", text.lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", t).strip()


def fold(tok: str) -> str:
    return tok[:-1] if len(tok) > 3 and tok.endswith("s") and not tok.endswith("ss") else tok


def tokenize(text: str) -> list[str]:
    return [fold(t) for t in normalize(text).split() if t not in STOPWORDS]


# (slug, libellé, [(type, mots-clés utilisateur, (prix_min, prix_max), variantes, a_une_couleur)])
CATEGORIES = [
    ("telephones", "Téléphones & tablettes", [
        ("Smartphone", ["smartphone", "téléphone", "portable"], (40000, 220000), ["A12 64 Go", "A20 128 Go", "X5 128 Go", "X7 256 Go", "Pro 8 256 Go"], True),
        ("Téléphone à touches", ["téléphone", "touches"], (6000, 15000), ["Double SIM", "Robuste", "Lampe torche"], True),
        ("Tablette", ["tablette"], (60000, 180000), ["10 pouces 64 Go", "8 pouces 32 Go", "11 pouces 128 Go"], True)]),
    ("accessoires", "Accessoires & audio", [
        ("Chargeur rapide", ["chargeur"], (3000, 9000), ["20 W", "33 W", "65 W"], False),
        ("Écouteurs sans fil", ["écouteurs", "oreillette"], (5000, 25000), ["Bluetooth 5.3", "Étanches", "Réduction de bruit"], True),
        ("Batterie externe", ["batterie", "powerbank"], (6000, 20000), ["10000 mAh", "20000 mAh"], True),
        ("Coque de protection", ["coque"], (1500, 5000), ["Transparente", "Antichoc"], True),
        ("Enceinte Bluetooth", ["enceinte", "haut-parleur"], (8000, 45000), ["Portable", "Étanche", "Puissante"], True)]),
    ("mode-femme", "Mode femme", [
        ("Pagne wax 6 yards", ["pagne", "wax", "tissu"], (7000, 30000), ["motif Baobab", "motif Soleil", "motif Calebasse", "motif Savane"], True),
        ("Robe en wax", ["robe", "wax"], (12000, 40000), ["coupe évasée", "coupe droite", "manches longues"], True),
        ("Ensemble pagne", ["ensemble", "pagne"], (15000, 45000), ["haut et jupe", "haut et pantalon"], True),
        ("Sac à main", ["sac", "sacoche"], (8000, 35000), ["simili cuir", "tissu wax", "grand format"], True),
        ("Sandales", ["sandales", "chaussures"], (5000, 18000), ["plates", "à talon", "cuir"], True)]),
    ("mode-homme", "Mode homme", [
        ("Chemise en bazin", ["chemise", "bazin"], (12000, 35000), ["manches longues", "col mao"], True),
        ("Boubou brodé", ["boubou"], (25000, 90000), ["brodé main", "brodé machine"], True),
        ("Polo", ["polo"], (6000, 15000), ["coton", "piqué"], True),
        ("Baskets", ["baskets", "chaussures", "sneakers"], (12000, 45000), ["running", "urbaines", "cuir"], True),
        ("Casquette", ["casquette"], (2000, 6000), ["réglable", "brodée"], True)]),
    ("maison", "Maison & cuisine", [
        ("Casserole inox", ["casserole", "cuisine"], (5000, 20000), ["16 cm", "20 cm", "set de 3"], False),
        ("Ventilateur", ["ventilateur"], (12000, 45000), ["sur pied", "de table", "rechargeable"], True),
        ("Bouilloire électrique", ["bouilloire"], (7000, 18000), ["1,7 L", "2 L"], True),
        ("Set de literie", ["literie", "drap"], (15000, 60000), ["2 places", "1 place", "coton"], True),
        ("Lampe solaire", ["lampe", "solaire"], (4000, 25000), ["rechargeable", "avec panneau", "extérieure"], False)]),
    ("electromenager", "Électroménager", [
        ("Réfrigérateur", ["réfrigérateur", "frigo"], (140000, 450000), ["150 L", "250 L", "300 L"], True),
        ("Mixeur", ["mixeur", "blender"], (10000, 40000), ["blender 1,5 L", "multifonction"], True),
        ("Fer à repasser", ["fer", "repasser"], (6000, 20000), ["vapeur", "sec"], True),
        ("Climatiseur", ["climatiseur", "clim"], (180000, 450000), ["1 CV", "1,5 CV"], False),
        ("Cuiseur à riz", ["cuiseur", "riz"], (12000, 35000), ["1,8 L", "2,8 L"], True)]),
    ("beaute", "Beauté & soins", [
        ("Beurre de karité", ["karité", "beurre"], (1500, 6000), ["pur 250 g", "pur 500 g", "parfumé"], False),
        ("Huile de coco", ["huile", "coco"], (2000, 7000), ["vierge 250 ml", "bio 500 ml"], False),
        ("Parfum", ["parfum"], (6000, 40000), ["pour femme", "pour homme", "unisexe"], False),
        ("Savon noir", ["savon"], (1000, 4000), ["traditionnel", "au karité"], False),
        ("Tondeuse", ["tondeuse"], (8000, 28000), ["rechargeable", "sans fil"], True)]),
    ("informatique", "Informatique", [
        ("Ordinateur portable", ["ordinateur", "laptop", "pc"], (180000, 650000), ["15,6 pouces 8 Go", "14 pouces 16 Go", "15,6 pouces 4 Go"], True),
        ("Souris sans fil", ["souris"], (2500, 8000), ["ergonomique", "compacte"], True),
        ("Clé USB", ["clé", "usb"], (3000, 12000), ["32 Go", "64 Go", "128 Go"], False),
        ("Disque dur externe", ["disque", "stockage"], (28000, 60000), ["1 To", "2 To"], True),
        ("Imprimante", ["imprimante"], (55000, 160000), ["jet d'encre", "laser"], False)]),
    ("sport", "Sport & loisirs", [
        ("Ballon de football", ["ballon", "foot"], (4000, 15000), ["taille 5", "taille 4", "entraînement"], True),
        ("Maillot de football", ["maillot", "foot"], (6000, 18000), ["domicile", "extérieur"], True),
        ("Sac de sport", ["sac", "sport"], (7000, 20000), ["30 L", "50 L"], True),
        ("Tapis de yoga", ["tapis", "yoga"], (4000, 12000), ["6 mm", "10 mm"], True),
        ("Haltères", ["haltères", "musculation"], (5000, 25000), ["2 x 5 kg", "2 x 10 kg"], False)]),
]


@dataclass(frozen=True)
class Product:
    idx: int
    item_id: str
    name: str
    brand: str
    category: str          # slug
    category_label: str
    subcategory: str       # type de produit
    price: int             # XOF unitaire
    color: str             # '' si non applicable
    rating: float
    in_stock: bool
    popularity: float
    slug: str
    keywords: tuple        # mots-clés "utilisateur" du type
    variant: str

    def tokens(self) -> set:
        return set(tokenize(" ".join([self.name, self.brand, self.category_label, self.subcategory, " ".join(self.keywords)])))


def _round_price(x: float) -> int:
    step = 1000 if x >= 100000 else 500 if x >= 10000 else 100
    return int(round(x / step) * step)


class Catalog:
    def __init__(self, products: list[Product]):
        self.products = products
        self.by_id = {p.item_id: p for p in products}
        self.index: dict[str, list[int]] = {}
        for p in products:
            for tok in p.tokens():
                self.index.setdefault(tok, []).append(p.idx)
        self.vocab = set(self.index)
        self._cache: dict[tuple, tuple] = {}
        self.categories = [(slug, label) for slug, label, _ in CATEGORIES]
        # termes "larges" (>= 12 résultats) pour le scénario des filtres
        self.broad_terms = sorted(t for t, ids in self.index.items() if len(ids) >= 12 and len(t) >= 4 and not t.isdigit())
        self.oos_terms = [t for t in OUT_OF_CATALOG_TERMS if not self.search(t)]
        self.by_category: dict[str, list[Product]] = {}
        for p in products:
            if p.in_stock:
                self.by_category.setdefault(p.category, []).append(p)

    # ------------------------------------------------------------------ construction
    @classmethod
    def build(cls, catalog_seed: int, per_type: int = 6) -> "Catalog":
        rng = derive_rng(catalog_seed, "catalog")
        products: list[Product] = []
        for slug, label, types in CATEGORIES:
            for tname, kws, (lo, hi), variants, has_color in types:
                combos = list(iproduct(BRANDS, variants))
                rng.shuffle(combos)
                for brand, variant in combos[:per_type]:
                    color = rng.choice(COLORS) if has_color else ""
                    name = f"{tname} {brand} {variant}" + (f" {color}" if color else "")
                    price = _round_price(rng.triangular(lo, hi, lo + 0.35 * (hi - lo)))
                    idx = len(products)
                    products.append(Product(
                        idx=idx, item_id=f"P{idx + 1:05d}", name=name, brand=brand, category=slug, category_label=label,
                        subcategory=tname, price=price, color=color,
                        rating=round(min(4.9, max(2.8, rng.gauss(4.2, 0.4))), 1), in_stock=rng.random() < 0.93,
                        popularity=rng.lognormvariate(0, 0.8), slug=normalize(f"{tname} {brand} {variant} {color}").replace(" ", "-"),
                        keywords=tuple(kws), variant=color))
        return cls(products)

    # ------------------------------------------------------------------ recherche
    @staticmethod
    def order(prods, sort: str):
        if sort == "price_asc":
            return sorted(prods, key=lambda p: (p.price, p.idx))
        if sort == "price_desc":
            return sorted(prods, key=lambda p: (-p.price, p.idx))
        if sort == "rating":
            return sorted(prods, key=lambda p: (-p.rating, -p.popularity, p.idx))
        return sorted(prods, key=lambda p: (-p.popularity, p.idx))   # relevance / popularity

    def search(self, term: str) -> list[Product]:
        toks = tuple(tokenize(term))
        if not toks:
            return []
        hit = self._cache.get(toks)
        if hit is None:
            sets = [set(self.index.get(t, ())) for t in toks]
            ids = set.intersection(*sets) if sets else set()
            hit = tuple(self.order([self.products[i] for i in ids], "relevance"))
            self._cache[toks] = hit
        return list(hit)

    @staticmethod
    def apply_filters(prods, filters: dict) -> list[Product]:
        out = []
        for p in prods:
            if "brand" in filters and p.brand != filters["brand"]:
                continue
            if "color" in filters and p.color != filters["color"]:
                continue
            if "price_max" in filters and p.price > filters["price_max"]:
                continue
            if "price_min" in filters and p.price < filters["price_min"]:
                continue
            if "rating_min" in filters and p.rating < filters["rating_min"]:
                continue
            if filters.get("in_stock") and not p.in_stock:
                continue
            out.append(p)
        return out

    def filter_candidates(self, current: list[Product], filters: dict) -> list[tuple]:
        """Filtres possibles sur l'ensemble courant : (nom, valeur, nombre_de_résultats_après)."""
        n = len(current)
        cands = []
        if n == 0:
            return cands

        def add(name, value):
            f = dict(filters)
            f[name] = value
            cnt = len(self.apply_filters(current, {name: value}))
            if cnt < n:
                cands.append((name, value, cnt))

        if "brand" not in filters:
            for b in sorted({p.brand for p in current}):
                add("brand", b)
        if "color" not in filters:
            for c in sorted({p.color for p in current if p.color}):
                add("color", c)
        prices = sorted(p.price for p in current)
        if "price_max" not in filters:
            for q in (0.25, 0.5, 0.75):
                add("price_max", _round_price(prices[int(q * (n - 1))]))
        if "price_min" not in filters:
            for q in (0.5, 0.75):
                add("price_min", _round_price(prices[int(q * (n - 1))]))
        if "rating_min" not in filters:
            for r in (4.0, 4.5):
                add("rating_min", r)
        if "in_stock" not in filters:
            add("in_stock", True)
        # dédoublonnage (nom, valeur)
        seen, uniq = set(), []
        for c in cands:
            if (c[0], c[1]) not in seen:
                seen.add((c[0], c[1]))
                uniq.append(c)
        return uniq

    # ------------------------------------------------------------------ génération de requêtes
    def pick_target(self, rng, fav_categories) -> Product:
        """Produit visé par l'utilisateur (en stock), pondéré par ses catégories favorites et la popularité."""
        if fav_categories and rng.random() < 0.7:
            pool = self.by_category.get(rng.choice(fav_categories)) or []
        else:
            pool = []
        if not pool:
            pool = [p for p in self.products if p.in_stock]
        return rng.choices(pool, weights=[p.popularity for p in pool], k=1)[0]

    def make_query(self, rng, target: Product) -> str:
        """Requête valide (>= 1 résultat, contient le produit visé)."""
        kw = rng.choice(target.keywords)
        r = rng.random()
        if r < 0.40:
            term = kw
        elif r < 0.58 and target.color:
            term = f"{kw} {target.color}"
        elif r < 0.78:
            term = f"{kw} {target.brand.lower()}"
        elif r < 0.85:
            term = target.brand.lower()
        elif r < 0.93:
            term = f"{target.subcategory.split()[0].lower()} {target.variant or target.brand.lower()}".strip()
        else:
            term = " ".join(target.name.split()[:3]).lower()
        if not any(p.idx == target.idx for p in self.search(term)):
            term = kw
        return term

    def make_typo_query(self, rng, good_term: str) -> str:
        """Dégrade la requête (faute de frappe) jusqu'à obtenir ZÉRO résultat."""
        words = good_term.split()
        order = sorted(range(len(words)), key=lambda i: -len(words[i]))
        for _ in range(30):
            i = order[0] if rng.random() < 0.6 else rng.choice(order)
            w = normalize(words[i]).replace(" ", "")
            if len(w) < 4:
                continue
            op = rng.choice(["swap", "drop", "dup", "sub"])
            k = rng.randrange(1, len(w) - 1)
            if op == "swap":
                cand = w[:k] + w[k + 1] + w[k] + w[k + 2:]
            elif op == "drop":
                cand = w[:k] + w[k + 1:]
            elif op == "dup":
                cand = w[:k] + w[k] + w[k:]
            else:
                cand = w[:k] + rng.choice("aeioucsnr") + w[k + 1:]
            if fold(cand) in self.vocab or cand == w:
                continue
            bad = " ".join(words[:i] + [cand] + words[i + 1:])
            if not self.search(bad):
                return bad
        return good_term + "xx"

    def make_unavailable_query(self, rng, target: Product) -> str:
        """Requête hors catalogue ou sur-spécifiée, vérifiée à zéro résultat."""
        for _ in range(20):
            r = rng.random()
            if r < 0.6 and self.oos_terms:
                term = rng.choice(self.oos_terms)
            else:
                other = rng.choice([p for p in self.products if p.category != target.category])
                term = f"{rng.choice(target.keywords)} {rng.choice(other.keywords)}"
            if not self.search(term):
                return term
        return self.make_typo_query(rng, rng.choice(target.keywords))

    # ------------------------------------------------------------------ sorties
    @staticmethod
    def item_obj(p: Product, qty: int = 1) -> dict:
        return {"item_id": p.item_id, "item_name": p.name, "item_brand": p.brand, "item_category": p.category_label,
                "item_category2": p.subcategory, "item_variant": p.color or None, "price": p.price, "quantity": qty}

    def write_csv(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["item_id", "item_name", "item_brand", "item_category", "item_category_slug", "item_category2",
                        "item_variant", "price_xof", "currency", "rating", "in_stock", "popularity_weight"])
            for p in self.products:
                w.writerow([p.item_id, p.name, p.brand, p.category_label, p.category, p.subcategory, p.color,
                            p.price, "XOF", p.rating, int(p.in_stock), round(p.popularity, 4)])


def load_catalog_csv(path: Path) -> dict:
    """Charge product_catalog.csv -> {item_id: {name, brand, category, category2, price, variant}} (pour les validateurs)."""
    out = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out[r["item_id"]] = {"name": r["item_name"], "brand": r["item_brand"], "category": r["item_category"],
                                 "category2": r["item_category2"], "price": int(r["price_xof"]), "variant": r["item_variant"] or None}
    return out
