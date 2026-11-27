#!/usr/bin/env python3
"""
Agrégateur de bons plans multi-sources -> public/deals.json

- Aucune clé API : uniquement des flux RSS publics.
- Chaque appel réseau est isolé dans un try/except : un flux bloqué,
  en erreur HTTP ou en timeout n'interrompt jamais les autres.
- Doublons éliminés, bruit filtré (coques, câbles, protections...),
  offres notées par mots-clés + pourcentage/prix visibles.
- 4 offres max par catégorie + une section « Pépites repérées hors Dealabs ».
- Si TOUS les flux échouent, l'ancien deals.json est conservé (pas d'écrasement).
"""

from __future__ import annotations

import json
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import feedparser
import requests
from bs4 import BeautifulSoup

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = ROOT / "public" / "deals.json"

MAX_PER_CATEGORY = 4
MAX_EXTERNAL = 6
REQUEST_TIMEOUT = 15  # secondes
PAUSE_BETWEEN_REQUESTS = 1.0  # politesse envers les serveurs

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5",
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.8,de;q=0.6",
}

# Catégories Dealabs. Plusieurs URL possibles par catégorie : si une URL
# change ou renvoie une erreur, les autres prennent le relais.
DEALABS_CATEGORIES = [
    {
        "id": "hot",
        "name": "Les plus hot",
        "emoji": "🔥",
        "feeds": ["https://www.dealabs.com/rss/hot"],
    },
    {
        "id": "high-tech",
        "name": "High-Tech",
        "emoji": "💻",
        "feeds": ["https://www.dealabs.com/rss/groupe/high-tech"],
    },
    {
        "id": "gaming",
        "name": "Gaming",
        "emoji": "🎮",
        "feeds": [
            "https://www.dealabs.com/rss/groupe/jeux-video",
            "https://www.dealabs.com/rss/groupe/consoles-jeux-video",
        ],
    },
    {
        "id": "maison",
        "name": "Maison",
        "emoji": "🏠",
        "feeds": [
            "https://www.dealabs.com/rss/groupe/maison-habitat",
            "https://www.dealabs.com/rss/groupe/maison-jardin",
        ],
    },
]

# Ordre dans lequel les catégories « piochent » les offres : les catégories
# thématiques d'abord, « hot » récupère ensuite ce qui reste. Cela évite
# qu'une même offre apparaisse dans deux catégories.
SELECTION_ORDER = ["high-tech", "gaming", "maison", "hot"]

# Sources hors Dealabs -> section « Pépites repérées hors Dealabs »
EXTERNAL_SOURCES = [
    {"name": "camelcamelcamel", "url": "https://fr.camelcamelcamel.com/top_drops/feed"},
    {"name": "mydealz", "url": "https://www.mydealz.de/rss/hot"},
]

# Bruit : accessoires génériques à exclure (comparaison sans accents, minuscules).
# FR + EN + DE (mydealz).
NOISE_PATTERNS = [
    r"\bcoques?\b", r"\betuis?\b", r"\bhousses?\b",
    r"\bcables?\b", r"\bcordons?\b", r"\brallonges?\b",
    r"protections? d'?ecran", r"protege[- ]ecran", r"verres? trempes?",
    r"\bfilms? (de )?protection", r"\bfilms? protecteurs?",
    r"\badaptateurs?\b", r"\bsupports? (de )?(telephone|smartphone|voiture)",
    r"\bporte[- ]cles?\b", r"\bdragonnes?\b", r"\bstylets?\b",
    r"\bscreen protectors?\b", r"\bphone cases?\b", r"\bcharging cables?\b",
    r"\bhulle\b", r"\bhuelle\b", r"\bkabel\b", r"\bpanzerglas\b",
    r"\bschutzfolie\b", r"\bschutzglas\b", r"\badapter\b",
]
NOISE_RE = re.compile("|".join(NOISE_PATTERNS), re.IGNORECASE)

# Mots-clés intéressants -> points (comparaison sans accents, minuscules).
KEYWORDS = {
    r"\brtx\b": 6, r"\bradeon\b": 4, r"\bryzen\b": 4, r"\bcore i[579]\b": 3,
    r"\bssd\b": 5, r"\bnvme\b": 4, r"\boled\b": 5, r"\bqled\b": 3,
    r"\bps5\b": 6, r"\bplaystation\b": 5, r"\bxbox\b": 4,
    r"\bnintendo\b": 5, r"\bswitch\b": 4, r"\bsteam deck\b": 5,
    r"\blego\b": 5, r"\bdyson\b": 5, r"\broborock\b": 4,
    r"\bcasques?\b": 3, r"\bheadset\b": 3, r"\bkopfhorer\b": 3,
    r"\bclaviers?\b": 3, r"\bkeyboard\b": 3, r"\btastatur\b": 3,
    r"\bairpods\b": 4, r"\bipad\b": 4, r"\bmacbook\b": 5, r"\biphone\b": 3,
    r"\bpixel\b": 3, r"\bgalaxy\b": 3, r"\bkindle\b": 3,
    r"\bmoniteur\b": 3, r"\becran\b": 2, r"\bmonitor\b": 3,
    r"\btv\b": 2, r"\btelevise": 2, r"\bsony\b": 2, r"\bbose\b": 3,
    r"\bgratuit\b": 4, r"\bkostenlos\b": 4, r"\bfree\b": 2,
    r"\berreur de prix\b": 6, r"\bpreisfehler\b": 6,
}
KEYWORD_RES = [(re.compile(p, re.IGNORECASE), pts) for p, pts in KEYWORDS.items()]

# Prix : "29,99€", "29.99 €", "€29.99", "1 299€", "1.299€", "EUR 49"
_NUM = r"((?:\d{1,3}(?:[ .  ]\d{3})+|\d+)(?:[.,]\d{1,2})?)"
PRICE_RE = re.compile(
    rf"(?:(?:€|\beur)\s?{_NUM})"
    rf"|(?:(?<![\d.,]){_NUM}\s?(?:€|eur\b|euros?\b))",
    re.IGNORECASE,
)
# Pourcentage de réduction : "-40%", "40 %", "40% off", "Price dropped 25%"
PERCENT_RE = re.compile(r"-?\s?(\d{1,2})\s?%")


# --------------------------------------------------------------------------- #
# Utilitaires
# --------------------------------------------------------------------------- #

def log(msg: str) -> None:
    print(msg, flush=True)


def strip_accents(text: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c)
    )


def normalize_for_match(text: str) -> str:
    return strip_accents(text or "").lower()


def html_to_text(html: str) -> str:
    if not html:
        return ""
    try:
        text = BeautifulSoup(html, "html.parser").get_text(" ", strip=True)
    except Exception:
        text = re.sub(r"<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", text).strip()


def canonical_link(url: str) -> str:
    """Lien sans paramètres de tracking ni fragment, pour la déduplication."""
    try:
        parts = urlsplit(url.strip())
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"), "", ""))
    except Exception:
        return (url or "").strip().lower()


def title_key(title: str) -> str:
    """Titre réduit à ses lettres/chiffres, pour repérer les doublons inter-sources."""
    t = normalize_for_match(title)
    t = PRICE_RE.sub(" ", t)
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return " ".join(t.split())[:70]


def extract_price(*texts: str) -> str | None:
    for text in texts:
        if not text:
            continue
        m = PRICE_RE.search(text)
        if m:
            raw = (m.group(1) or m.group(2) or "").replace(" ", " ").replace(" ", " ")
            raw = raw.strip()
            if raw:
                return f"{raw}€" if not raw.endswith("€") else raw
    return None


def extract_discount(*texts: str) -> int | None:
    best = None
    for text in texts:
        if not text:
            continue
        for m in PERCENT_RE.finditer(text):
            val = int(m.group(1))
            if 5 <= val <= 95 and (best is None or val > best):
                best = val
    return best


def is_noise(title: str) -> bool:
    return bool(NOISE_RE.search(normalize_for_match(title)))


def score_deal(title: str, summary: str, price: str | None, discount: int | None) -> int:
    text = normalize_for_match(f"{title} {summary[:300]}")
    title_norm = normalize_for_match(title)
    score = 0
    for regex, pts in KEYWORD_RES:
        if regex.search(title_norm):
            score += pts           # mot-clé dans le titre : poids plein
        elif regex.search(text):
            score += max(1, pts // 2)  # seulement dans le résumé : demi-poids
    if price:
        score += 2
    if discount:
        score += min(10, discount // 5)  # jusqu'à +10 pour -50 % et plus
    return score


# --------------------------------------------------------------------------- #
# Récupération des flux
# --------------------------------------------------------------------------- #

def fetch_feed(url: str) -> tuple[list, str | None]:
    """Retourne (entrées, erreur). Ne lève jamais d'exception."""
    try:
        resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return [], f"HTTP {resp.status_code}"
        parsed = feedparser.parse(resp.content)
        entries = list(parsed.get("entries", []))
        if not entries:
            reason = "flux vide"
            if getattr(parsed, "bozo", False):
                reason += f" ({type(parsed.get('bozo_exception')).__name__})"
            return [], reason
        return entries, None
    except requests.exceptions.Timeout:
        return [], "timeout"
    except requests.exceptions.RequestException as exc:
        return [], f"réseau : {type(exc).__name__}"
    except Exception as exc:  # parsing ou autre imprévu
        return [], f"erreur : {type(exc).__name__}: {exc}"


def merchant_info(entry) -> tuple[str | None, str | None]:
    """Dealabs/mydealz exposent parfois <pepper:merchant name=".." price=".."/>."""
    try:
        m = entry.get("pepper_merchant")
        if isinstance(m, dict):
            return m.get("name") or None, m.get("price") or None
    except Exception:
        pass
    return None, None


def entry_to_deal(entry, source: str, category: str | None) -> dict | None:
    try:
        title = html_to_text(entry.get("title", "")).strip()
        link = (entry.get("link") or "").strip()
        if not title or not link:
            return None

        summary = html_to_text(entry.get("summary", "") or entry.get("description", ""))
        merchant, merchant_price = merchant_info(entry)

        price = extract_price(merchant_price or "", title, summary[:400])
        discount = extract_discount(title, summary[:400])

        published = None
        ts = entry.get("published_parsed") or entry.get("updated_parsed")
        if ts:
            try:
                published = datetime(*ts[:6], tzinfo=timezone.utc).isoformat()
            except Exception:
                published = None

        return {
            "title": title,
            "link": link,
            "price": price,
            "discount": discount,
            "merchant": merchant,
            "source": source,
            "category": category,
            "published": published,
            "score": score_deal(title, summary, price, discount),
        }
    except Exception as exc:
        log(f"   ! entrée ignorée ({type(exc).__name__}: {exc})")
        return None


class Deduper:
    def __init__(self) -> None:
        self.links: set[str] = set()
        self.titles: set[str] = set()

    def seen(self, deal: dict) -> bool:
        return canonical_link(deal["link"]) in self.links or title_key(deal["title"]) in self.titles

    def add(self, deal: dict) -> None:
        self.links.add(canonical_link(deal["link"]))
        self.titles.add(title_key(deal["title"]))


def collect(feed_urls: list[str], source: str, category: str | None, status: list) -> list[dict]:
    deals: list[dict] = []
    for url in feed_urls:
        entries, error = fetch_feed(url)
        status.append({"source": source, "url": url, "ok": error is None,
                       "items": len(entries), "error": error})
        if error:
            log(f"   ✗ {url} -> {error}")
        else:
            log(f"   ✓ {url} -> {len(entries)} entrées")
        for entry in entries:
            deal = entry_to_deal(entry, source, category)
            if deal:
                deals.append(deal)
        time.sleep(PAUSE_BETWEEN_REQUESTS)
    return deals


def clean_and_rank(deals: list[dict]) -> list[dict]:
    """Retire le bruit et les doublons internes, trie par score décroissant."""
    local = Deduper()
    kept = []
    for d in deals:
        if is_noise(d["title"]):
            continue
        if local.seen(d):
            continue
        local.add(d)
        kept.append(d)
    kept.sort(key=lambda d: (d["score"], d["published"] or ""), reverse=True)
    return kept


def public_fields(deal: dict) -> dict:
    return {k: deal[k] for k in ("title", "link", "price", "discount", "merchant",
                                 "source", "published", "score")}


# --------------------------------------------------------------------------- #
# Programme principal
# --------------------------------------------------------------------------- #

def main() -> int:
    status: list[dict] = []
    global_dedupe = Deduper()

    # 1) Dealabs, par catégorie
    raw_by_cat: dict[str, list[dict]] = {}
    for cat in DEALABS_CATEGORIES:
        log(f"→ Dealabs / {cat['name']}")
        raw_by_cat[cat["id"]] = clean_and_rank(collect(cat["feeds"], "Dealabs", cat["id"], status))

    selected: dict[str, list[dict]] = {}
    for cat_id in SELECTION_ORDER:
        picks = []
        for d in raw_by_cat.get(cat_id, []):
            if len(picks) >= MAX_PER_CATEGORY:
                break
            if global_dedupe.seen(d):
                continue
            global_dedupe.add(d)
            picks.append(public_fields(d))
        selected[cat_id] = picks

    categories = [
        {"id": c["id"], "name": c["name"], "emoji": c["emoji"], "deals": selected.get(c["id"], [])}
        for c in DEALABS_CATEGORIES
    ]

    # 2) Sources hors Dealabs
    external_raw: list[dict] = []
    for src in EXTERNAL_SOURCES:
        log(f"→ {src['name']}")
        external_raw.extend(collect([src["url"]], src["name"], None, status))

    external = []
    for d in clean_and_rank(external_raw):
        if len(external) >= MAX_EXTERNAL:
            break
        if global_dedupe.seen(d):  # déjà présent côté Dealabs
            continue
        global_dedupe.add(d)
        external.append(public_fields(d))

    total = len(external) + sum(len(c["deals"]) for c in categories)
    if total == 0:
        log("⚠ Aucune offre récupérée (tous les flux en échec ?) : deals.json conservé tel quel.")
        return 0

    payload = {
        "updated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "external": external,
        "categories": categories,
        "sources_status": status,
    }

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUTPUT_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(OUTPUT_FILE)

    ok = sum(1 for s in status if s["ok"])
    log(f"✔ {total} offres écrites dans {OUTPUT_FILE.relative_to(ROOT)} "
        f"({ok}/{len(status)} flux OK)")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # filet de sécurité ultime : le workflow ne casse pas
        log(f"✗ Erreur inattendue : {type(exc).__name__}: {exc}")
        sys.exit(0)
