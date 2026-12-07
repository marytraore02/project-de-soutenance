"""Scénarios comportementaux et simulateur de session.

Parcours étudié : arrivée -> recherche -> résultats -> fiche produit -> panier -> commande.
Chaque session reçoit UN scénario principal connu du générateur ; la vérité terrain est
construite à partir de ce qui a RÉELLEMENT été émis (jamais injectée dans le flux d'événements).
"""
from __future__ import annotations

import math
from urllib.parse import quote_plus

from .catalog import PER_PAGE, Catalog, Product
from .common import uuid4, wchoice_map, hex_id
from .event_schema import CURRENCY, STEP_RANK, STEPS

S1, S2, S3, S4, S5, S6, S7 = ("S1_NORMAL", "S2_SEARCH_NO_RESULTS", "S3_FILTER_OVERRESTRICTION", "S4_SLOW_LOADING",
                              "S5_ADD_TO_CART_FAILURE", "S6_CHECKOUT_FORM_DIFFICULTY", "S7_PAYMENT_FAILURE")
SCENARIO_IDS = [S1, S2, S3, S4, S5, S6, S7]

# ---------------------------------------------------------------- règles de détection de référence
DETECTION_RULES = {
    "NONE": "Aucune règle de friction ne doit se déclencher (contrôle négatif ; un abandon sans friction reste possible).",
    "R01_NO_RESULTS": "Au moins un search_no_results avec has_active_filters=false (zéro résultat sur la requête elle-même).",
    "R02_FILTER_OVERRESTRICTION": "Au moins 3 filter_applied (action=add) et results_count_after du dernier <= thresholds.filter_final_results_max (2).",
    "R03_SLOW_LOAD": "page_view / search_results_viewed / search_no_results / view_item avec load_time_ms > thresholds.slow_load_ms (3000), "
                     "ou app_error error_type=page_load_timeout.",
    "R04_ADD_TO_CART_ERROR": "Au moins un app_error error_type=add_to_cart_failed (>= 2 en 60 s sur le même article = clics répétés).",
    "R05_CHECKOUT_FORM_ERROR": "Au moins un checkout_error error_type=validation_error.",
    "R06_PAYMENT_FAILURE": "Au moins un checkout_error error_type in (payment_failed, payment_timeout).",
}

SCENARIO_DEFS = {
    S1: dict(name="Parcours normal", primary_issue="none", rule="NONE",
             description="Recherche, consultation, ajout au panier et commande sans friction (variantes : tri, filtre raisonnable, retour arrière, 2e article, retrait). "
                         "Une part configurable abandonne sans friction (contrôle négatif)."),
    S2: dict(name="Recherche sans résultat", primary_issue="search_no_results", rule="R01_NO_RESULTS",
             description="Requête mal orthographiée ou hors catalogue -> 0 résultat -> reformulation éventuelle."),
    S3: dict(name="Filtres infructueux", primary_issue="filter_over_restriction", rule="R02_FILTER_OVERRESTRICTION",
             description="Empilement de filtres qui réduit les résultats à presque rien (ou zéro)."),
    S4: dict(name="Chargement lent", primary_issue="slow_loading", rule="R03_SLOW_LOAD",
             description="Chargement très long des résultats ou de la fiche produit (variante : expiration puis rechargement)."),
    S5: dict(name="Échec d'ajout au panier", primary_issue="add_to_cart_error", rule="R04_ADD_TO_CART_ERROR",
             description="Le bouton d'ajout échoue, l'utilisateur répète son action (clics répétés)."),
    S6: dict(name="Difficulté de validation", primary_issue="checkout_form_error", rule="R05_CHECKOUT_FORM_ERROR",
             description="Erreurs de formulaire (livraison ou paiement), corrections, abandon possible."),
    S7: dict(name="Échec de paiement", primary_issue="payment_failure", rule="R06_PAYMENT_FAILURE",
             description="Paiement refusé ou expiré, nouvelle tentative (éventuellement autre mode) ou abandon."),
}

STAGE_RANK = {"search": 1, "results": 2, "product": 3, "cart": 4, "checkout": 5, "payment": 6}

WEB_ORIGIN = "https://www.boutique-demo.example"
APP_ORIGIN = "app://boutique-demo"
NET_FACTOR = {"wifi": 1.0, "4g": 1.25, "3g": 1.8}
DEVICE_LOAD_FACTOR = {"desktop": 0.85, "tablet": 0.95, "mobile": 1.0}
LOAD_BASE = {"home": 700, "category": 800, "search_results": 850, "product": 950, "cart": 500,
             "checkout_shipping": 650, "checkout_payment": 600, "order_confirmation": 500}
MAX_GAP_MS = 15 * 60 * 1000

ATC_ERRORS = [("CART_API_TIMEOUT", 504, 0.30), ("CART_INTERNAL_ERROR", 500, 0.30), ("CART_STOCK_CONFLICT", 409, 0.15),
              ("CART_SESSION_EXPIRED", 401, 0.10), ("NETWORK_ERROR", None, 0.15)]
SHIP_FIELDS = [("phone", "INVALID_PHONE_FORMAT"), ("address", "REQUIRED_FIELD_EMPTY"), ("city", "UNSUPPORTED_ZONE"),
               ("full_name", "REQUIRED_FIELD_EMPTY"), ("phone", "INVALID_LENGTH")]
PAY_FIELDS = {"mobile_money": [("wallet_number", "INVALID_FORMAT"), ("wallet_number", "INVALID_LENGTH")],
              "card": [("card_number", "INVALID_FORMAT"), ("card_expiry", "INVALID_FORMAT"), ("card_cvv", "INVALID_LENGTH")]}
PAY_FAILS = {"mobile_money": [("MM_INSUFFICIENT_FUNDS", "payment_failed", 402), ("MM_USER_CANCELLED", "payment_failed", 402),
                               ("MM_TIMEOUT", "payment_timeout", 504), ("MM_PROVIDER_UNAVAILABLE", "payment_failed", 503)],
             "card": [("CARD_DECLINED", "payment_failed", 402), ("3DS_FAILED", "payment_failed", 402),
                      ("GATEWAY_TIMEOUT", "payment_timeout", 504), ("GATEWAY_ERROR", "payment_failed", 502)]}
PAY_OK_WAIT = {"cash_on_delivery": (2500, 0.5), "mobile_money": (35000, 0.5), "card": (15000, 0.5)}
PAY_FAIL_WAIT = {"payment_failed": {"mobile_money": (20000, 0.5), "card": (6000, 0.5)},
                 "payment_timeout": {"mobile_money": (100000, 0.2), "card": (40000, 0.2)}}


class Abandon(Exception):
    def __init__(self, stage):
        super().__init__(stage)
        self.stage = stage


class Plan:
    """Décisions de comportement prises au début de la session (tout est ensuite déroulé de façon cohérente)."""

    def __init__(self, scenario_id):
        self.scenario_id = scenario_id
        self.recover = True
        self.natural_abandon_stage = None
        self.search_failures = 0
        self.filter_steps = 0
        self.slow_stage = None
        self.slow_variant = None
        self.slow_done = False
        self.atc_failures = 0
        self.atc_mode = "same_item"
        self.form_step = None
        self.form_errors = 0
        self.payment_failures = 0
        self.back_count = 0
        self.extra_item = False
        self.remove_item = False
        self.skip_view_cart = False
        self.sort_change = False
        self.light_filter = False
        self.refine = False
        self.quantity = 1


def issue_stage_rank(scenario_id, plan):
    return {S1: 0, S2: 1, S3: 2, S4: STAGE_RANK.get(plan.slow_stage or "results", 2), S5: 4, S6: 5, S7: 6}[scenario_id]


def make_plan(rng, scenario_id, ctx, cfg) -> Plan:
    b = cfg["behavior"]
    p = Plan(scenario_id)
    if scenario_id != S1:
        prob = b["recovery_rate"][scenario_id] + b["recovery_device_modifier"][ctx["device_type"]]
        p.recover = rng.random() < min(0.98, max(0.02, prob))
    if scenario_id == S2:
        p.search_failures = wchoice_map(rng, b["search_failures"])
    elif scenario_id == S3:
        p.filter_steps = wchoice_map(rng, b["filter_steps"])
    elif scenario_id == S4:
        p.slow_stage = wchoice_map(rng, b["slow_stage"])
        p.slow_variant = wchoice_map(rng, b["slow_variant"])
    elif scenario_id == S5:
        p.atc_failures = wchoice_map(rng, b["atc_failures"])
        p.atc_mode = "same_item" if rng.random() < 0.7 else "other_item"
    elif scenario_id == S6:
        p.form_step = "shipping" if rng.random() < 0.65 else "payment"
        p.form_errors = wchoice_map(rng, b["form_errors"])
    elif scenario_id == S7:
        p.payment_failures = wchoice_map(rng, b["payment_failures"])
    # variantes de navigation
    p.back_count = wchoice_map(rng, b["p_back_navigation"])
    p.extra_item = rng.random() < b["p_second_item"]
    if p.extra_item:
        # p_remove_item est défini par rapport à l'ensemble des sessions : P(remove | 2 articles) = p_remove / p_second
        p.remove_item = rng.random() < min(1.0, b["p_remove_item"] / max(b["p_second_item"], 1e-9))
    p.skip_view_cart = rng.random() < b["p_skip_view_cart"]
    p.sort_change = rng.random() < b["p_sort_change"]
    p.light_filter = rng.random() < b["p_light_filter"]
    p.refine = rng.random() < b["p_refine_search"]
    p.quantity = wchoice_map(rng, b["p_quantity"])
    # abandon "naturel" (sans lien avec la friction)
    abandon_prob = b["natural_abandon_rate"] if scenario_id == S1 else (b["post_recovery_abandon_rate"] if p.recover else 0.0)
    if rng.random() < abandon_prob:
        floor = issue_stage_rank(scenario_id, p) if scenario_id != S1 else 0
        allowed = [(s, w) for s, w in (("product", 0.35), ("cart", 0.35), ("checkout", 0.30)) if STAGE_RANK[s] > floor]
        if allowed:
            p.natural_abandon_stage = rng.choices([a[0] for a in allowed], weights=[a[1] for a in allowed], k=1)[0]
            if p.natural_abandon_stage == "cart":
                p.skip_view_cart = False
            if p.natural_abandon_stage in ("product",):
                p.extra_item = False
    return p


class SearchState:
    def __init__(self, term, unfiltered):
        self.term = term
        self.unfiltered = unfiltered
        self.filters: dict = {}
        self.sort = "relevance"
        self.results = unfiltered
        self.query = "q=" + quote_plus(term)


class Session:
    def __init__(self, rng, cfg, catalog: Catalog, ctx: dict, plan: Plan):
        self.rng, self.cfg, self.cat, self.ctx, self.plan = rng, cfg, catalog, ctx, plan
        self.b, self.th, self.timing = cfg["behavior"], cfg["thresholds"], cfg["timing"]
        self.t = ctx["start_ms"]
        self.last_ts = -1
        self.events: list = []
        self.n = 0
        self.cart: dict = {}
        self.page_url = self.page_path = self.referrer = None
        self.uid_active = ctx["identified_from"] == "start"
        self.web = ctx["platform"] == "web"
        self.origin = WEB_ORIGIN if self.web else APP_ORIGIN
        self.speed = self.b["device_speed"][ctx["device_type"]]
        self.net = NET_FACTOR[ctx["connection_type"]]
        self.dev_load = DEVICE_LOAD_FACTOR[ctx["device_type"]] * (0.9 if not self.web else 1.0)
        self.max_rank = 0
        self.issue_count = 0
        self.issue_stage = None
        self.purchased = False
        self.st: SearchState | None = None
        self.target: Product | None = None
        self.last_load = 0
        self.slow_abandon_stage = None
        self.last_payment_type = None

    # ------------------------------------------------------------------ primitives
    def think(self, kind, mult=1.0):
        med, sig = self.timing[kind]
        ms = self.rng.lognormvariate(math.log(med), sig) * self.speed * mult
        self.t += int(min(max(ms, 250), MAX_GAP_MS))

    def wait(self, med, sig):
        self.t += int(min(max(self.rng.lognormvariate(math.log(med), sig), 300), MAX_GAP_MS))

    def emit(self, name, step, /, **props):
        if self.t <= self.last_ts:
            self.t = self.last_ts + 1
        self.last_ts = self.t
        c = self.ctx
        rec = {
            "event_id": uuid4(self.rng), "event_name": name, "event_timestamp": self.t, "collector_timestamp": None,
            "distinct_id": c["distinct_id"], "user_id": c["user_id"] if self.uid_active else None,
            "device_id": c["device_id"], "session_id": c["session_id"], "session_index": c["session_index"], "event_index": self.n,
            "platform": c["platform"], "device_type": c["device_type"], "os_name": c["os_name"], "os_version": c["os_version"],
            "browser_name": c["browser_name"], "browser_version": c["browser_version"], "app_version": c["app_version"],
            "screen_width": c["screen_width"], "screen_height": c["screen_height"], "connection_type": c["connection_type"],
            "language": c["language"], "timezone": c["timezone"], "geo_country": c["geo_country"], "geo_city": c["geo_city"],
            "page_url": self.page_url, "page_path": self.page_path, "referrer": self.referrer,
            "utm_source": c["utm_source"], "utm_medium": c["utm_medium"], "utm_campaign": c["utm_campaign"],
            "consent_analytics": c["consent_analytics"],
        }
        props = {"funnel_step": step, **props}
        self.events.append((self.t, rec, props))
        self.n += 1
        r = STEP_RANK[step]
        if r > self.max_rank:
            self.max_rank = r

    def mark_issue(self, step):
        self.issue_count += 1
        if self.issue_stage is None:
            self.issue_stage = step

    def set_page(self, path, query="", referrer=None):
        self.referrer = referrer if self.web else None
        self.page_path = path
        self.page_url = self.origin + path + (("?" + query) if query else "")

    def load_time(self, page_type, nav="navigate"):
        base = LOAD_BASE[page_type] * NET_FACTOR[self.ctx["connection_type"]] * self.dev_load
        ms = self.rng.lognormvariate(math.log(base), 0.35)
        if nav == "back":
            ms = max(120.0, ms * 0.25)
        cap = self.th["normal_max_load_ms"]
        if ms > cap:   # plafond "doux" : évite un pic artificiel exactement au plafond
            ms = cap * (0.80 + 0.18 * self.rng.random())
        return int(ms)

    def slow_load(self):
        med = 6500 * (1.35 if self.ctx["connection_type"] == "3g" else 1.0)
        ms = self.rng.lognormvariate(math.log(med), 0.45)
        return int(min(30000, max(self.th["slow_load_ms"] + 500, ms)))

    def go(self, page_type, path, title, step, query="", nav="navigate", load_ms=None):
        prev = self.page_url
        if load_ms is None:
            load_ms = self.load_time(page_type, nav)
        self.t += load_ms + self.rng.randint(5, 40)
        self.set_page(path, query, referrer=(self.referrer if nav == "reload" else prev))
        self.last_load = load_ms
        self.emit("page_view", step, page_type=page_type, page_title=title, load_time_ms=load_ms, navigation_type=nav)
        return load_ms

    def nav_maybe_slow(self, stage, page_type, path, title, step, query=""):
        """Navigation ; applique la lenteur du scénario S4 si elle est prévue à cette étape."""
        p = self.plan
        if p.scenario_id == S4 and p.slow_stage == stage and not p.slow_done:
            p.slow_done = True
            if p.slow_variant == "timeout_reload":
                resp = self.rng.randint(15000, 30000)
                self.t += resp
                self.emit("app_error", step, error_type="page_load_timeout", error_code="PAGE_LOAD_TIMEOUT", http_status=504,
                          item_id=None, attempt=1, response_time_ms=resp)
                self.mark_issue(step)
                if not p.recover:
                    raise Abandon(stage)
                self.think("reload_wait")
                load = self.slow_load() if self.rng.random() < 0.35 else None
                if load is not None:
                    self.mark_issue(step)
                return self.go(page_type, path, title, step, query, nav="reload", load_ms=load)
            load = self.slow_load()
            self.mark_issue(step)
            if not p.recover:
                self.slow_abandon_stage = stage
            return self.go(page_type, path, title, step, query, load_ms=load)
        return self.go(page_type, path, title, step, query)

    def check_slow_abandon(self):
        if self.slow_abandon_stage:
            self.think("leave_pause")
            raise Abandon(self.slow_abandon_stage)

    # ------------------------------------------------------------------ panier
    def cart_value(self):
        return sum(p.price * q for p, q in self.cart.values())

    def cart_units(self):
        return sum(q for _, q in self.cart.values())

    def cart_items(self):
        return [self.cat.item_obj(p, q) for p, q in self.cart.values()]

    # ------------------------------------------------------------------ phases
    def run(self):
        stage = None
        try:
            self.landing()
            self.search_phase()
            product = self.select_and_view(set(), slow=True)
            self.add_to_cart_phase(product)
            self.cart_phase()
            self.checkout_phase()
        except Abandon as a:
            stage = a.stage
        return stage

    def landing(self):
        p = self.rng.random()
        if p < self.b["p_landing_home"]:
            path, ptype, title = "/", "home", "Accueil"
        else:
            slug, label = self.rng.choice([c for c in self.cat.categories if c[0] in self.ctx["fav_cats"]] or self.cat.categories)
            path, ptype, title = f"/categorie/{slug}", "category", label
        self.set_page(path, referrer=self.ctx["ext_referrer"])
        self.last_load = self.load_time(ptype)
        self.emit("session_start", "arrival", landing_page=path, is_first_session=self.ctx["session_index"] == 1)
        self.t += self.rng.randint(3, 30)
        self.emit("page_view", "arrival", page_type=ptype, page_title=title, load_time_ms=self.last_load, navigation_type="navigate")

    # ---- recherche
    def run_search(self, term, think_kind):
        rng = self.rng
        stype = "suggestion" if rng.random() < self.b["p_search_suggestion"] else "typed"
        self.think(think_kind)
        self.emit("search_submitted", "search", search_term=term, search_type=stype, query_length=len(term))
        results = self.cat.search(term)
        self.st = SearchState(term, results)
        self.nav_maybe_slow("results", "search_results", "/recherche", f"Recherche : {term}", "results", query=self.st.query)
        self.t += rng.randint(10, 60)
        if not results:
            self.emit("search_no_results", "search", search_term=term, results_count=0, active_filters={}, has_active_filters=False,
                      suggestions_shown=rng.random() < 0.5, load_time_ms=self.last_load)
            self.mark_issue("search")
        else:
            self.emit_results_viewed()
        return results

    def emit_results_viewed(self):
        st = self.st
        self.emit("search_results_viewed", "results", search_term=st.term, results_count=len(st.results), page_number=1,
                  results_per_page=PER_PAGE, sort_by=st.sort, active_filters=dict(st.filters),
                  result_item_ids=[p.item_id for p in st.results[:PER_PAGE]], load_time_ms=self.last_load, item_list_name="search_results")

    def search_phase(self):
        p, rng = self.plan, self.rng
        self.target = self.cat.pick_target(rng, self.ctx["fav_cats"])
        if p.scenario_id == S2:
            good = self.cat.make_query(rng, self.target)
            for i in range(p.search_failures):
                r = rng.random()
                bad = self.cat.make_typo_query(rng, good) if r < 0.6 else self.cat.make_unavailable_query(rng, self.target)
                self.run_search(bad, "landing_to_search" if i == 0 else "reformulate")
                self.think("no_result_pause")
            if not p.recover:
                raise Abandon("search")
            self.run_search(good, "reformulate")
        elif p.scenario_id == S3:
            term = rng.choice(self.cat.broad_terms)
            self.run_search(term, "landing_to_search")
            self.filter_trap()
        else:
            term = self.cat.make_query(rng, self.target)
            self.run_search(term, "landing_to_search")
            if p.scenario_id == S1 and p.refine:   # reformulation "douce" : la 1re recherche avait des résultats
                self.think("reformulate")
                self.run_search(self.cat.make_query(rng, self.target), "reformulate")
        self.check_slow_abandon()

    def update_results(self):
        st = self.st
        st.results = Catalog.order(Catalog.apply_filters(st.unfiltered, st.filters), st.sort)

    def apply_filter(self, name, value):
        st = self.st
        before = len(st.results)
        st.filters[name] = value
        self.update_results()
        self.think("filter_step")
        self.emit("filter_applied", "results", search_term=st.term, filter_name=name, filter_value=str(value), action="add",
                  active_filters=dict(st.filters), results_count_before=before, results_count_after=len(st.results),
                  result_item_ids=[p.item_id for p in st.results[:PER_PAGE]])

    def clear_filters(self):
        st = self.st
        before = len(st.results)
        st.filters = {}
        self.update_results()
        self.think("filter_step")
        self.emit("filter_applied", "results", search_term=st.term, filter_name="all", filter_value="*", action="clear_all",
                  active_filters={}, results_count_before=before, results_count_after=len(st.results),
                  result_item_ids=[p.item_id for p in st.results[:PER_PAGE]])

    def filter_trap(self):
        """S3 : empile des filtres jusqu'à <= filter_final_results_max résultats (ou zéro)."""
        p, st, rng = self.plan, self.st, self.rng
        n0 = len(st.unfiltered)
        final_max = self.th["filter_final_results_max"]
        goal = max(1, final_max)
        steps = 0
        while steps < 7:
            cur = st.results
            if len(cur) <= final_max and steps >= p.filter_steps:
                break
            cands = self.cat.filter_candidates(cur, st.filters)
            if not cands:
                # dernier recours : plafond de prix sur le 2e prix le plus bas
                prices = sorted(x.price for x in cur)
                if len(prices) > final_max and "price_max" not in st.filters:
                    cands = [("price_max", prices[min(final_max, len(prices)) - 1], final_max)]
                else:
                    break
            if steps + 1 < p.filter_steps:
                tgt = n0 * (goal / n0) ** ((steps + 1) / p.filter_steps)
                best = min(cands, key=lambda c: (abs(c[2] - tgt), rng.random()))
            else:
                best = min(cands, key=lambda c: (c[2], rng.random()))
            self.apply_filter(best[0], best[1])
            self.mark_issue("results")
            steps += 1
            if len(st.results) == 0:
                self.t += rng.randint(10, 60)
                self.emit("search_no_results", "results", search_term=st.term, results_count=0, active_filters=dict(st.filters),
                          has_active_filters=True, suggestions_shown=rng.random() < 0.5, load_time_ms=self.last_load)
                break
        # sortie du goulot
        if not p.recover:
            self.think("leave_pause")
            raise Abandon("results")
        narrow_ok = any(x.in_stock for x in st.results[:PER_PAGE])
        if narrow_ok and rng.random() < 0.4:
            return   # choisit parmi les rares résultats restants
        self.think("no_result_pause")
        self.clear_filters()

    def choose_item(self, exclude):
        st, rng = self.st, self.rng
        shown = st.results[:PER_PAGE]
        pool = [x for x in shown if x.in_stock and x.item_id not in exclude]
        if not pool:
            raise RuntimeError("aucun article sélectionnable dans les résultats affichés")
        i = min(int(rng.expovariate(0.4)), len(pool) - 1)
        return pool[i], shown.index(pool[i]) + 1

    def results_interactions(self):
        """Tri / filtre raisonnable dans les parcours sans friction de recherche."""
        p, st, rng = self.plan, self.st, self.rng
        if p.sort_change and len(st.results) > 3:
            prev = st.sort
            st.sort = rng.choice([s for s in ("price_asc", "price_desc", "rating", "popularity") if s != prev])
            self.update_results()
            self.think("sort_step")
            self.emit("sort_changed", "results", search_term=st.term, sort_by_previous=prev, sort_by=st.sort,
                      results_count=len(st.results), result_item_ids=[x.item_id for x in st.results[:PER_PAGE]])
        if p.light_filter and p.scenario_id in (S1, S4, S5, S6, S7) and len(st.results) >= 8:
            n = len(st.results)
            cands = [c for c in self.cat.filter_candidates(st.results, st.filters) if c[2] >= max(4, 0.3 * n) and c[2] <= 0.85 * n]
            if cands:
                c = rng.choice(cands)
                self.apply_filter(c[0], c[1])
                if not any(x.in_stock for x in st.results[:PER_PAGE]):   # garde-fou : jamais de liste sans article disponible
                    self.clear_filters()

    def select_and_view(self, exclude, slow=False, back=False):
        """select_item -> page produit -> view_item. Retourne le produit consulté."""
        p, st, rng = self.plan, self.st, self.rng
        if slow and not back and p.scenario_id not in (S2, S3):
            self.results_interactions()
        elif slow and not back:
            self.results_interactions()
        item, pos = self.choose_item(exclude)
        self.think("results_to_select")
        self.emit("select_item", "results", item_list_name="search_results", index=pos, items=[self.cat.item_obj(item, 1)], search_term=st.term)
        self.nav_maybe_slow("product", "product", f"/produit/{item.slug}-{item.item_id.lower()}", item.name, "product")
        self.t += rng.randint(10, 80)
        self.emit("view_item", "product", currency=CURRENCY, value=item.price, items=[self.cat.item_obj(item, 1)],
                  availability="in_stock", load_time_ms=self.last_load)
        self.check_slow_abandon()
        # retours arrière vers les résultats (comparaison de produits)
        if slow and not back:
            seen = {item.item_id}
            for _ in range(p.back_count):
                alt_pool = [x for x in st.results[:PER_PAGE] if x.in_stock and x.item_id not in seen and x.item_id not in exclude]
                if not alt_pool:
                    break
                self.think("back_nav")
                self.go("search_results", "/recherche", f"Recherche : {st.term}", "results", st.query, nav="back")
                item2, pos2 = self.choose_item(seen | exclude)
                self.think("results_to_select")
                self.emit("select_item", "results", item_list_name="search_results", index=pos2, items=[self.cat.item_obj(item2, 1)], search_term=st.term)
                self.go("product", f"/produit/{item2.slug}-{item2.item_id.lower()}", item2.name, "product")
                self.t += rng.randint(10, 80)
                self.emit("view_item", "product", currency=CURRENCY, value=item2.price, items=[self.cat.item_obj(item2, 1)],
                          availability="in_stock", load_time_ms=self.last_load)
                seen.add(item2.item_id)
                item = item2
        return item

    def add_success(self, item, qty, attempt):
        if item.item_id in self.cart:
            self.cart[item.item_id][1] += qty
        else:
            self.cart[item.item_id] = [item, qty]
        self.emit("add_to_cart", "cart", currency=CURRENCY, value=item.price * qty, items=[self.cat.item_obj(item, qty)], attempt=attempt,
                  cart_value=self.cart_value(), cart_item_count=self.cart_units(), result="success")

    def atc_error(self, item, attempt):
        rng = self.rng
        code, status, _ = rng.choices(ATC_ERRORS, weights=[e[2] for e in ATC_ERRORS], k=1)[0]
        resp = rng.randint(8000, 15000) if code in ("CART_API_TIMEOUT", "NETWORK_ERROR") else rng.randint(250, 1400)
        self.t += resp
        self.emit("app_error", "cart", error_type="add_to_cart_failed", error_code=code, http_status=status, item_id=item.item_id,
                  attempt=attempt, response_time_ms=resp)
        self.mark_issue("cart")

    def add_to_cart_phase(self, item):
        p, rng = self.plan, self.rng
        if p.natural_abandon_stage == "product":
            self.think("product_dwell")
            raise Abandon("product")
        qty = p.quantity
        self.think("product_dwell")
        if p.scenario_id == S5:
            for i in range(1, p.atc_failures + 1):
                if i > 1:
                    self.think("retry_click")
                self.atc_error(item, i)
            if not p.recover:
                self.think("leave_pause")
                raise Abandon("cart")
            if p.atc_mode == "other_item":
                self.think("back_nav")
                self.go("search_results", "/recherche", f"Recherche : {self.st.term}", "results", self.st.query, nav="back")
                pool = [x for x in self.st.results[:PER_PAGE] if x.in_stock and x.item_id != item.item_id]
                if pool:
                    item = self.select_and_view({item.item_id}, back=True)
                    self.think("product_dwell")
                    self.add_success(item, qty, 1)
                else:
                    self.go("product", f"/produit/{item.slug}-{item.item_id.lower()}", item.name, "product", nav="back")
                    self.think("retry_click")
                    self.add_success(item, qty, p.atc_failures + 1)
            else:
                self.think("retry_click")
                self.add_success(item, qty, p.atc_failures + 1)
        else:
            self.add_success(item, qty, 1)
        if p.extra_item:
            self.think("to_cart")
            self.go("search_results", "/recherche", f"Recherche : {self.st.term}", "results", self.st.query, nav="back")
            pool = [x for x in self.st.results[:PER_PAGE] if x.in_stock and x.item_id not in self.cart]
            if pool:
                item2 = self.select_and_view(set(self.cart), back=True)
                self.think("product_dwell")
                self.add_success(item2, 1, 1)
            else:
                p.extra_item = False
                p.remove_item = False

    def cart_phase(self):
        p = self.plan
        if p.skip_view_cart and p.natural_abandon_stage != "cart":
            return
        self.think("to_cart")
        self.go("cart", "/panier", "Panier", "cart")
        self.t += self.rng.randint(10, 60)
        self.emit("view_cart", "cart", currency=CURRENCY, value=self.cart_value(), items=self.cart_items(), cart_item_count=self.cart_units())
        if p.natural_abandon_stage == "cart":
            self.think("product_dwell")
            raise Abandon("cart")
        if p.remove_item and len(self.cart) >= 2:
            self.think("to_cart")
            key = list(self.cart)[self.rng.randrange(len(self.cart))]
            item, qty = self.cart.pop(key)
            self.emit("remove_from_cart", "cart", currency=CURRENCY, value=item.price * qty, items=[self.cat.item_obj(item, qty)],
                      cart_value=self.cart_value(), cart_item_count=self.cart_units())

    # ---- commande
    def shipping_fee(self, tier, subtotal):
        if tier == "retrait_boutique" or subtotal >= self.cfg["shipping"]["free_shipping_threshold_xof"]:
            return 0
        if tier == "point_relais":
            return 1000
        return 2000 if self.ctx["is_capital"] else 3000

    def checkout_phase(self):
        p, rng, c = self.plan, self.rng, self.ctx
        subtotal = self.cart_value()
        items = self.cart_items()
        count = self.cart_units()
        self.think("cart_to_checkout")
        if c["identified_from"] == "checkout":
            self.uid_active = True
        self.emit("begin_checkout", "checkout", currency=CURRENCY, value=subtotal, items=items, cart_item_count=count)
        self.go("checkout_shipping", "/commande/livraison", "Livraison", "checkout")
        if p.natural_abandon_stage == "checkout":
            self.think("shipping_form")
            raise Abandon("checkout")
        # ---- livraison
        tier = wchoice_map(rng, self.b["shipping_mix"])
        fee = self.shipping_fee(tier, subtotal)
        attempt = 1
        if p.scenario_id == S6 and p.form_step == "shipping":
            for i in range(p.form_errors):
                self.think("shipping_form" if i == 0 else "form_correction")
                fld, code = rng.choice(SHIP_FIELDS)
                self.emit("checkout_error", "checkout", step="shipping", error_type="validation_error", error_code=code, error_field=fld,
                          attempt=attempt, payment_type=None, currency=CURRENCY, cart_value=subtotal, http_status=None)
                self.mark_issue("checkout")
                attempt += 1
            if not p.recover:
                self.think("leave_pause")
                raise Abandon("checkout")
            self.think("form_correction")
        else:
            self.think("shipping_form")
        self.emit("add_shipping_info", "checkout", currency=CURRENCY, value=subtotal, items=items, shipping_tier=tier, shipping=fee,
                  attempt=attempt, result="validated")
        # ---- paiement
        self.think("payment_choice")
        self.go("checkout_payment", "/commande/paiement", "Paiement", "payment")
        needs_form = p.scenario_id == S6 and p.form_step == "payment"
        if needs_form or p.scenario_id == S7:
            ptype = "mobile_money" if rng.random() < 0.62 else "card"
        else:
            ptype = wchoice_map(rng, self.b["payment_mix"][c["device_type"]])
        operator = rng.choice(["operateur_A", "operateur_B", "operateur_C"])
        pattempt = 0
        form_attempt = 1
        if needs_form:
            for i in range(p.form_errors):
                self.think("payment_choice" if i == 0 else "form_correction")
                fld, code = rng.choice(PAY_FIELDS[ptype])
                self.emit("checkout_error", "payment", step="payment", error_type="validation_error", error_code=code, error_field=fld,
                          attempt=form_attempt, payment_type=ptype, currency=CURRENCY, cart_value=subtotal, http_status=None)
                self.mark_issue("payment")
                form_attempt += 1
            if not p.recover:
                self.think("leave_pause")
                raise Abandon("payment")
            self.think("form_correction")
        else:
            self.think("payment_choice")
        total = subtotal + fee
        fails = p.payment_failures
        while True:
            pattempt += 1
            self.emit("add_payment_info", "payment", currency=CURRENCY, value=subtotal, items=items, payment_type=ptype,
                      wallet_operator=operator if ptype == "mobile_money" else None, shipping=fee, total_amount=total,
                      attempt=pattempt, result="submitted")
            self.last_payment_type = ptype
            if pattempt <= fails and ptype in PAY_FAILS:   # le paiement à la livraison n'échoue jamais
                code, etype, status = rng.choice(PAY_FAILS[ptype])
                med, sig = PAY_FAIL_WAIT[etype][ptype]
                self.wait(med, sig)
                self.emit("checkout_error", "payment", step="payment", error_type=etype, error_code=code, error_field=None,
                          attempt=pattempt, payment_type=ptype, currency=CURRENCY, cart_value=subtotal, http_status=status)
                self.mark_issue("payment")
                if pattempt == fails and not p.recover:
                    self.think("leave_pause")
                    raise Abandon("payment")
                final_try = pattempt == fails
                if rng.random() < (0.40 if final_try else 0.25):   # changement de mode de paiement
                    other = "card" if ptype == "mobile_money" else "mobile_money"
                    # le paiement à la livraison ne peut pas échouer : proposé seulement à ceux qui doivent récupérer
                    ptype = rng.choice([other, "cash_on_delivery"]) if p.recover else other
                self.think("retry_pay")
                continue
            break
        self.wait(*PAY_OK_WAIT[ptype])
        self.go("order_confirmation", "/commande/confirmation", "Confirmation de commande", "confirmation")
        self.t += rng.randint(20, 90)
        self.purchased = True
        self.emit("purchase", "confirmation", transaction_id=hex_id(rng, "TX", 10).upper(), currency=CURRENCY, value=subtotal,
                  tax=round(subtotal * self.cfg["shipping"]["vat_rate_percent"] / (100 + self.cfg["shipping"]["vat_rate_percent"])),
                  shipping=fee, total_amount=total, items=items, payment_type=ptype, shipping_tier=tier, payment_attempts=pattempt,
                  result="success")


def build_truth(sess: Session, abandon_stage) -> dict:
    p = sess.plan
    d = SCENARIO_DEFS[p.scenario_id]
    friction = p.scenario_id != S1
    return {
        "session_id": sess.ctx["session_id"],
        "scenario_id": p.scenario_id,
        "primary_issue": d["primary_issue"],
        "issue_stage": (sess.issue_stage or "none") if friction else "none",
        "expected_friction": "true" if friction else "false",
        "expected_outcome": "purchase" if sess.purchased else "abandon",
        "expected_detection_rule": d["rule"],
        "recovered": ("true" if p.recover else "false") if friction else "",
        "attempts": sess.issue_count if friction else 0,
        "final_stage": STEPS[sess.max_rank],
        "n_events": sess.n,
    }
