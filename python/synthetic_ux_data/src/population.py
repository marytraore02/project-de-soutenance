"""Population synthétique : utilisateurs pseudonymisés, terminaux, géographie, acquisition.

Le profil d'un utilisateur est recalculé de façon déterministe à partir de (seed, index) :
aucun état par utilisateur n'est conservé en mémoire pendant la génération.
Toutes les valeurs sont fictives ; les proportions sont des paramètres de simulation.
"""
from __future__ import annotations

from .common import derive_rng, hex_id, wchoice_map

# code -> (fuseau IANA, [(ville, poids, est_capitale)])
COUNTRIES = {
    "CI": ("Africa/Abidjan", [("Abidjan", 70, True), ("Bouaké", 12, False), ("Yamoussoukro", 8, False), ("San-Pédro", 10, False)]),
    "SN": ("Africa/Dakar", [("Dakar", 68, True), ("Thiès", 14, False), ("Saint-Louis", 8, False), ("Touba", 10, False)]),
    "ML": ("Africa/Bamako", [("Bamako", 75, True), ("Sikasso", 10, False), ("Ségou", 8, False), ("Kayes", 7, False)]),
    "BF": ("Africa/Ouagadougou", [("Ouagadougou", 62, True), ("Bobo-Dioulasso", 38, False)]),
    "BJ": ("Africa/Porto-Novo", [("Cotonou", 62, True), ("Porto-Novo", 18, False), ("Parakou", 20, False)]),
    "TG": ("Africa/Lome", [("Lomé", 80, True), ("Kara", 20, False)]),
    "NE": ("Africa/Niamey", [("Niamey", 75, True), ("Zinder", 25, False)]),
}

# --- terminaux
ANDROID_VERSIONS = (["9", "10", "11", "12", "13", "14", "15"], [4, 12, 18, 18, 20, 18, 10])
IOS_VERSIONS = (["16.7", "17.5", "17.6", "18.1", "18.3", "26.0"], [6, 14, 18, 24, 22, 16])
IPADOS_VERSIONS = (["16.7", "17.6", "18.2"], [20, 40, 40])
WINDOWS_VERSIONS = (["10", "11"], [55, 45])
MACOS_VERSIONS = (["13.6", "14.5", "15.1"], [25, 40, 35])
APP_VERSIONS = (["3.4.1", "3.5.0", "3.6.2", "3.7.0"], [10, 20, 35, 35])

SCREENS = {
    ("mobile", "Android"): [(360, 800), (360, 640), (412, 915), (360, 780), (393, 873), (384, 854), (320, 658)],
    ("mobile", "iOS"): [(375, 667), (390, 844), (393, 852), (414, 896), (430, 932)],
    ("tablet", "Android"): [(800, 1280), (768, 1024), (810, 1080)],
    ("tablet", "iPadOS"): [(768, 1024), (810, 1080), (820, 1180), (1024, 1366)],
    ("desktop", "Windows"): [(1366, 768), (1920, 1080), (1536, 864), (1280, 720), (1440, 900)],
    ("desktop", "macOS"): [(1440, 900), (1512, 982), (1728, 1117), (1280, 800)],
    ("desktop", "Linux"): [(1920, 1080), (1366, 768)],
}

BROWSERS = {  # OS -> ([navigateurs], [poids])
    "Android": (["Chrome", "Samsung Internet", "Opera", "Firefox"], [72, 15, 9, 4]),
    "iOS": (["Safari", "Chrome", "Firefox"], [76, 20, 4]),
    "iPadOS": (["Safari", "Chrome"], [85, 15]),
    "Windows": (["Chrome", "Edge", "Firefox", "Opera"], [60, 20, 12, 8]),
    "macOS": (["Safari", "Chrome", "Firefox"], [55, 40, 5]),
    "Linux": (["Firefox", "Chrome"], [55, 45]),
}
BROWSER_MAJOR = {"Chrome": (124, 141), "Edge": (124, 141), "Firefox": (125, 140), "Opera": (108, 120), "Samsung Internet": (23, 27)}

CONNECTION_BY_DEVICE = {
    "mobile": {"wifi": 0.12, "4g": 0.60, "3g": 0.28},
    "tablet": {"wifi": 0.50, "4g": 0.45, "3g": 0.05},
    "desktop": {"wifi": 0.70, "4g": 0.30},
}

# --- acquisition : nom -> (utm_source, utm_medium, campagnes, référent)
ACQ_WEB = {
    "direct": (0.28, None, None, [], None),
    "organic_google": (0.22, None, None, [], "https://www.google.com/"),
    "facebook_paid": (0.12, "facebook", "paid_social", ["promo_telephones", "soldes_fin_annee", "rentree_mode"], "https://l.facebook.com/"),
    "whatsapp_share": (0.10, "whatsapp", "social_share", ["partage_produit"], None),
    "tiktok_paid": (0.07, "tiktok", "paid_social", ["video_nouveautes", "soldes_fin_annee"], "https://www.tiktok.com/"),
    "instagram": (0.05, "instagram", "social", ["story_mode"], "https://l.instagram.com/"),
    "newsletter": (0.05, "newsletter", "email", ["newsletter_hebdo", "promo_telephones"], None),
    "sms": (0.05, "sms", "sms", ["sms_promo_flash"], None),
    "organic_bing": (0.06, None, None, [], "https://www.bing.com/"),
}
ACQ_APP = {
    "direct": (0.55, None, None, [], None),
    "push": (0.20, "push", "push_notification", ["push_panier_abandonne", "push_promo"], None),
    "whatsapp_share": (0.10, "whatsapp", "social_share", ["partage_produit"], None),
    "facebook_paid": (0.08, "facebook", "paid_social", ["promo_telephones"], None),
    "sms": (0.04, "sms", "sms", ["sms_promo_flash"], None),
    "newsletter": (0.03, "newsletter", "email", ["newsletter_hebdo"], None),
}

LANG_SUFFIX_RARE = ["fr-FR", "fr", "en-US", "en-GB"]


def _pick(rng, vw):
    return rng.choices(vw[0], weights=vw[1], k=1)[0]


def _make_device(rng, klass: str) -> dict:
    app_version = None
    browser = browser_version = None
    if klass == "web_mobile":
        platform, dtype, os_name = "web", "mobile", ("Android" if rng.random() < 0.80 else "iOS")
    elif klass == "android_app":
        platform, dtype, os_name = "android", "mobile", "Android"
    elif klass == "ios_app":
        platform, dtype, os_name = "ios", "mobile", "iOS"
    elif klass == "web_tablet":
        platform, dtype = "web", "tablet"
        os_name = "Android" if rng.random() < 0.55 else "iPadOS"
    else:  # web_desktop
        platform, dtype = "web", "desktop"
        os_name = rng.choices(["Windows", "macOS", "Linux"], weights=[80, 15, 5], k=1)[0]
    os_version = _pick(rng, {"Android": ANDROID_VERSIONS, "iOS": IOS_VERSIONS, "iPadOS": IPADOS_VERSIONS,
                             "Windows": WINDOWS_VERSIONS, "macOS": MACOS_VERSIONS, "Linux": (["6.5"], [1])}[os_name])
    if platform == "web":
        browser = _pick(rng, BROWSERS[os_name])
        if browser == "Safari":
            browser_version = os_version.split(".")[0] + ".0" if os_name != "macOS" else os_version.split(".")[0] + ".0"
        else:
            lo, hi = BROWSER_MAJOR[browser]
            browser_version = f"{rng.randint(lo, hi)}.0"
    else:
        app_version = _pick(rng, APP_VERSIONS)
    w, h = rng.choice(SCREENS[(dtype, os_name)])
    conn = wchoice_map(rng, CONNECTION_BY_DEVICE[dtype])
    return {"klass": klass, "platform": platform, "device_type": dtype, "os_name": os_name, "os_version": os_version,
            "browser_name": browser, "browser_version": browser_version, "app_version": app_version,
            "screen_width": w, "screen_height": h, "habitual_connection": conn, "device_id": hex_id(rng, "dev_", 12)}


def make_user(seed: int, uidx: int, cfg: dict, catalog) -> dict:
    pop = cfg["population"]
    rng = derive_rng(seed, "user", uidx)
    country = wchoice_map(rng, pop["country_mix"])
    tz, cities = COUNTRIES[country]
    city = rng.choices([c[0] for c in cities], weights=[c[1] for c in cities], k=1)[0]
    r = rng.random()
    lang = f"fr-{country}" if r < 0.70 else rng.choice(LANG_SUFFIX_RARE)
    primary = _make_device(rng, wchoice_map(rng, pop["platform_mix"]))
    devices = [primary]
    if rng.random() < pop["secondary_device_share"]:
        devices.append(_make_device(rng, wchoice_map(rng, pop["platform_mix"])))
    consent_p = pop["consent_analytics_share_web"] if primary["platform"] == "web" else pop["consent_analytics_share_app"]
    registered = rng.random() < pop["registered_user_share"]
    fav = rng.sample([c[0] for c in catalog.categories], k=rng.choice([1, 1, 2]))
    return {
        "uidx": uidx, "distinct_id": hex_id(rng, "d_", 16), "user_id": hex_id(rng, "u_", 12) if registered else None,
        "logged_in_at_start": rng.random() < pop["logged_in_at_start_share"], "consent": rng.random() < consent_p,
        "country": country, "tz": tz, "home_city": city, "language": lang, "devices": devices, "fav_cats": fav,
    }


def build_session_context(rng, user: dict, cfg: dict, session_id: str, session_index: int, start_ms: int) -> dict:
    """Contexte constant d'une session (appareil, réseau, géo, acquisition, identité)."""
    dev = user["devices"][0] if (len(user["devices"]) == 1 or rng.random() < 0.85) else user["devices"][1]
    conn = dev["habitual_connection"]
    if rng.random() > 0.80:
        conn = wchoice_map(rng, CONNECTION_BY_DEVICE[dev["device_type"]])
    country = user["country"]
    tz, cities = COUNTRIES[country]
    city, is_capital = next((c[0], c[2]) for c in cities if c[0] == user["home_city"])
    if rng.random() < 0.05:   # déplacement : autre ville du même pays
        c2 = rng.choice(cities)
        city, is_capital = c2[0], c2[2]
    table = ACQ_WEB if dev["platform"] == "web" else ACQ_APP
    acq = rng.choices(list(table), weights=[table[k][0] for k in table], k=1)[0]
    _, utm_source, utm_medium, campaigns, referrer = table[acq]
    utm_campaign = rng.choice(campaigns) if campaigns else None
    consent = user["consent"]
    if consent:
        distinct_id, device_id, user_id, sidx = user["distinct_id"], dev["device_id"], user["user_id"], session_index
        identified_from = None if not user_id else ("start" if user["logged_in_at_start"] else "checkout")
    else:   # mesure sans cookie : pseudonymes propres à la session, aucune identification
        distinct_id, device_id, user_id, sidx = hex_id(rng, "anon_", 16), hex_id(rng, "tmp_", 12), None, 1
        identified_from = None
    return {
        "session_id": session_id, "session_index": sidx, "start_ms": start_ms,
        "distinct_id": distinct_id, "user_id": user_id, "device_id": device_id, "identified_from": identified_from,
        "platform": dev["platform"], "device_type": dev["device_type"], "os_name": dev["os_name"], "os_version": dev["os_version"],
        "browser_name": dev["browser_name"], "browser_version": dev["browser_version"], "app_version": dev["app_version"],
        "screen_width": dev["screen_width"], "screen_height": dev["screen_height"], "connection_type": conn,
        "language": user["language"], "timezone": tz, "geo_country": country, "geo_city": city, "is_capital": is_capital,
        "utm_source": utm_source, "utm_medium": utm_medium, "utm_campaign": utm_campaign,
        "ext_referrer": referrer if dev["platform"] == "web" else None, "consent_analytics": consent,
        "fav_cats": user["fav_cats"],
    }
