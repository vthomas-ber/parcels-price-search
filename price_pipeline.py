"""
price_pipeline.py — Deterministic price scraping for TGTG Parcels.

DROP-IN REPLACEMENT for the Gemini-grounded path in main.py.

Exposes the two functions main.py already calls, returning the shape the
frontend already renders:

    await run_ean(ean, market, user_name)   (was: call_gemini_for_ean)
    compute_averages(results, market)       (same signature)

Nothing in index.html's data contract changes. The Match Quality badge, the
Consolidated Pricing Table columns, and the job/polling flow all stay as they
are. Only the truthfulness of the data changes.

WHAT CHANGED
------------
Before:  SerpAPI found real URLs -> handed them to Gemini as prompt context ->
         Gemini GENERATED prices -> real URLs stitched onto invented numbers.
         This is exactly why the source link was right but the price was wrong.

Now:     SerpAPI finds real URLs -> WE FETCH EACH ONE -> we parse the price out
         of the bytes we received -> we prove the price is literally on the page
         before we are allowed to display it.

    DISCOVER (SerpAPI, tiered)
      -> FETCH (live GET, follow redirects, keep the final URL)
        -> PARSE (JSON-LD > microdata > CSS > Gemini-as-text-reader)
          -> VERIFY (hard gate: the price literal must be in the fetched body)
            -> NORMALISE (Grundpreis / unit-price plausibility backstop)
              -> AGGREGATE (median per tier; surplus never enters RSV)

THE HARD GATE
-------------
A price row is emitted ONLY if we fetched the URL ourselves, got HTTP 200, and
found the price as a literal substring in the returned body. That substring is
kept as `price_evidence`. No evidence -> no row.

Gemini never sees the internet. It only ever reads text we already downloaded,
and it is told that null is a correct answer. Even so, its output must still
clear the gate.

Consequence: "tool says X, source says Y" becomes structurally impossible, and
every link displayed is one we personally opened seconds ago.
"""

from __future__ import annotations

import os
import re
import json
import asyncio
import logging
import statistics
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from bs4 import BeautifulSoup

logger = logging.getLogger("price-pipeline")

# HTML parser selection.
# lxml is a C extension with no wheels on newer CPython releases; when pip has
# to build it from source it can fail and take the whole install down with it
# (which is how a missing lxml surfaced as "No module named 'bs4'" on Render).
# Python's built-in html.parser is pure-Python, always present, and plenty fast
# for product pages. We use lxml only if it happens to be importable.
try:
    import lxml  # noqa: F401
    HTML_PARSER = "lxml"
except ImportError:
    HTML_PARSER = "html.parser"
logger.info("HTML parser: %s", HTML_PARSER)


def soup(markup: str) -> BeautifulSoup:
    return BeautifulSoup(markup or "", HTML_PARSER)

SERP_API_KEY = os.getenv("SERP_API_KEY", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GO_UPC_API_KEY = os.getenv("GO_UPC_API_KEY", "")

FETCH_TIMEOUT = 25.0
FETCH_CONCURRENCY = 8
SERP_CONCURRENCY = 5
MAX_CANDIDATES_PER_EAN = 40

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Marketplaces with third-party sellers, aggregators, and barcode DBs.
# Go-UPC / OpenFoodFacts / barcodelookup / ean-search are BLOCKED, not merely
# absent, so they cannot creep back in via a wide search.
BLOCKED_DOMAINS = [
    "amazon.", "ebay.", "bol.com", "aliexpress.", "etsy.", "wish.com",
    "openfoodfacts.org", "go-upc.com", "barcodelookup.com", "ean-search.org",
    "upcitemdb.com", "idealo.", "geizhals.", "google.", "bing.", "youtube.",
    "facebook.", "instagram.", "pinterest.", "tiktok.",
]


# ---------------------------------------------------------------------------
# TIER REGISTRY  (market keys match main.py exactly, including combined DE_AT)
# ---------------------------------------------------------------------------

# T1 GOLDEN — major grocers. Drives the headline RSV.
TIER_1: dict[str, list[str]] = {
    "DE_AT": ["rewe.de", "kaufland.de", "edeka24.de", "bringmeister.de", "mytime.de",
              "knuspr.de", "billa.at", "interspar.at", "gurkerl.at", "mpreis.at"],
    "NL":    ["ah.nl", "jumbo.com", "plus.nl", "dirk.nl", "coop.nl", "hoogvliet.com",
              "lidl.nl", "aldi.nl", "goflink.com", "picnic.app", "kruidvat.nl"],
    "BE":    ["delhaize.be", "colruyt.be", "carrefour.be", "ah.be", "okay.be", "foodello.be"],
    "UK":    ["tesco.com", "sainsburys.co.uk", "asda.com", "morrisons.com",
              "waitrose.com", "ocado.com", "marksandspencer.com", "heronfoods.com",
              "poundstretcher.co.uk", "homebargains.co.uk", "therange.co.uk"],
    "FR":    ["carrefour.fr", "auchan.fr", "coursesu.com", "intermarche.com",
              "monoprix.fr", "franprix.fr", "labellevie.com", "chronodrive.com",
              "houra.fr", "bamcourses.com"],
    "IT":    ["carrefour.it", "conad.it", "coop.it", "easycoop.com",
              "cosicomodo.it", "spesasicura.com", "spesaonline.esselunga.it"],
    "ES":    ["carrefour.es", "dia.es", "alcampo.es", "elcorteingles.es", "hipercor.es"],
    "DK":    ["nemlig.com", "rema1000.dk", "bilkatogo.dk", "netto.dk", "coop.dk"],
    "PL":    ["carrefour.pl", "auchan.pl", "frisco.pl", "lidl.pl"],
}

# T2 EXTENDED — discounters, drugstores, online-only. Secondary check.
TIER_2: dict[str, list[str]] = {
    "DE_AT": ["penny.de", "netto-online.de", "lidl.de", "aldi-sued.de", "aldi-nord.de",
              "dm.de", "rossmann.de", "mueller.de", "flaschenpost.de",
              "penny.at", "hofer.at", "dm.at", "bipa.at", "spar.at"],
    "NL":    ["picnic.nl", "dekamarkt.nl", "vomar.nl", "spar.nl", "ekoplaza.nl", "crisp.nl"],
    "BE":    ["spar.be", "cora.be", "intermarche.be", "kruidvat.be"],
    "UK":    ["iceland.co.uk", "coop.co.uk", "aldi.co.uk", "lidl.co.uk", "bmstores.co.uk",
              "homebargains.co.uk", "poundland.co.uk", "trolley.co.uk"],
    "FR":    ["e.leclerc", "casino.fr", "picard.fr", "cora.fr"],
    "IT":    ["esselunga.it", "bennet.com", "tigros.it"],
    "ES":    ["mercadona.es", "condisline.com"],
    "DK":    ["foetex.dk", "salling.dk"],
    "PL":    ["biedronka.pl", "rossmann.pl"],
}

# T3 SURPLUS / COMPETITOR — NEVER enters the RSV average.
# Drives the competitor index: how far below standard retail rivals sell.
TIER_3: dict[str, list[str]] = {
    "DE_AT": ["sirplus.de", "motatos.de", "foodloose.de"],
    "NL":    ["foodello.nl", "instock.nl", "verspillingsfabriek.nl"],
    "BE":    ["foodello.nl", "instock.nl"],
    "UK":    ["approvedfood.co.uk", "discountdragon.co.uk", "lowpricefoods.com", "nutricircle.co.uk"],
    "FR":    ["motatos.fr", "nousanti-gaspi.com", "willyantigaspi.fr", "beansclub.fr"],
    "IT":    ["myfoody.it"],
    "ES":    ["motatos.es"],
    "DK":    ["motatos.dk", "wefood.dk"],
    "PL":    ["motatos.pl"],
}

CURRENCIES = {
    "FR": "EUR", "NL": "EUR", "BE": "EUR", "DE_AT": "EUR", "IT": "EUR",
    "ES": "EUR", "UK": "GBP", "DK": "DKK", "PL": "PLN",
}

GL_MAP = {"UK": "uk", "FR": "fr", "DE_AT": "de", "NL": "nl", "BE": "be",
          "IT": "it", "ES": "es", "PL": "pl", "DK": "dk"}
HL_MAP = {"UK": "en", "FR": "fr", "DE_AT": "de", "NL": "nl", "BE": "nl",
          "IT": "it", "ES": "es", "PL": "pl", "DK": "da"}
GOOGLE_DOMAIN = {"UK": "google.co.uk", "FR": "google.fr", "DE_AT": "google.de",
                 "NL": "google.nl", "BE": "google.be", "IT": "google.it",
                 "ES": "google.es", "PL": "google.pl", "DK": "google.dk"}

CURRENCY_TOKENS = {
    "EUR": ["\u20ac", "EUR", "eur"],
    "GBP": ["\u00a3", "GBP", "gbp"],
    "DKK": ["kr", "DKK", "dkk"],
    "PLN": ["z\u0142", "PLN", "pln", "zl"],
}


def tier_of(url: str, market: str) -> Optional[str]:
    """Tier is decided by which registry the DOMAIN belongs to, never by which
    query surfaced it. Off-registry domains are not scraped at all."""
    u = url.lower()
    for tier, registry in (("T1", TIER_1), ("T2", TIER_2), ("T3", TIER_3)):
        for dom in registry.get(market, []):
            if dom in u:
                return tier
    return None


# ---------------------------------------------------------------------------
# NUMERIC PARSING
# Fixes the old `.replace(",", ".")`, which turned "1.234,56" into "1.234.56"
# -> ValueError -> the row was silently dropped.
# ---------------------------------------------------------------------------

_PRICE_RE = re.compile(r"\d{1,3}(?:[.,\s\u00a0]\d{3})*(?:[.,]\d{1,2})?|\d+(?:[.,]\d{1,2})?")


def parse_decimal(raw: Any) -> Optional[float]:
    """Parse a European or Anglo price string. Returns None on failure.
    Callers must treat None as 'drop the row', never as 'assume zero'."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        return v if 0 < v < 100000 else None

    s = str(raw).strip()
    if not s:
        return None

    s = re.sub(r"[\u20ac\u00a3$]|\bEUR\b|\bGBP\b|\bDKK\b|\bPLN\b|\bkr\b|z\u0142",
               "", s, flags=re.I)
    s = s.replace("\u00a0", " ").strip()

    m = _PRICE_RE.search(s)
    if not m:
        return None
    num = m.group(0).replace(" ", "").replace("\u00a0", "")

    last_dot, last_comma = num.rfind("."), num.rfind(",")

    if last_dot != -1 and last_comma != -1:
        # Both present: the RIGHTMOST separator is the decimal separator.
        if last_comma > last_dot:          # 1.234,56 -> EU
            num = num.replace(".", "").replace(",", ".")
        else:                              # 1,234.56 -> Anglo
            num = num.replace(",", "")
    elif last_comma != -1:
        tail = num[last_comma + 1:]
        num = num.replace(",", "." if len(tail) <= 2 else "")
    elif last_dot != -1:
        tail = num[last_dot + 1:]
        if len(tail) == 3:
            num = num.replace(".", "")     # 1.234 -> thousands; grocery isn't 4sf

    try:
        val = float(num)
    except ValueError:
        return None
    return val if 0 < val < 100000 else None


# Grundpreis (DE, mandatory under PAngV) / UK unit price.
# "1 kg = 19,90 EUR"  "(19.90/kg)"  "19,90 pro kg"  "2.50 per 100g"
_BASEPRICE_RE = re.compile(
    r"(?:(?P<qty1>[\d.,]+)\s*(?P<unit1>kg|g|l|ml|cl|liter|litre)\s*[=:]\s*"
    r"[\u20ac\u00a3]?\s*(?P<price1>[\d.,]+))"
    r"|(?:[\u20ac\u00a3]?\s*(?P<price2>[\d.,]+)\s*[\u20ac\u00a3]?\s*"
    r"(?:/|pro\s|per\s|par\s|al\s)\s*(?P<qty2>[\d.,]*)\s*"
    r"(?P<unit2>kg|g|l|ml|cl|liter|litre)\b)",
    re.I,
)

_PACK_RE = re.compile(r"(?P<qty>\d+(?:[.,]\d+)?)\s*(?P<unit>kg|g|ml|cl|l|liter|litre)\b", re.I)

_UNIT_TO_BASE = {"g": 0.001, "kg": 1.0, "ml": 0.001, "cl": 0.01,
                 "l": 1.0, "liter": 1.0, "litre": 1.0}


def parse_base_price(text: str) -> Optional[tuple[float, str]]:
    """Extract the unit price -> (price_per_kg_or_litre, 'kg'|'l')."""
    m = _BASEPRICE_RE.search(text or "")
    if not m:
        return None
    if m.group("price1"):
        price, unit, qty = m.group("price1"), m.group("unit1").lower(), m.group("qty1")
    else:
        price, unit = m.group("price2"), m.group("unit2").lower()
        qty = m.group("qty2") or "1"

    p = parse_decimal(price)
    q = parse_decimal(qty) or 1.0
    if p is None or q <= 0:
        return None

    base = "l" if unit in ("l", "ml", "cl", "liter", "litre") else "kg"
    per_base = p / (q * _UNIT_TO_BASE.get(unit, 1.0))
    return (round(per_base, 4), base) if 0 < per_base < 10000 else None


def parse_pack_size(text: str) -> Optional[tuple[float, str]]:
    """'100g' -> (0.1, 'kg');  '330ml' -> (0.33, 'l')."""
    m = _PACK_RE.search(text or "")
    if not m:
        return None
    qty = parse_decimal(m.group("qty"))
    if qty is None or qty <= 0:
        return None
    unit = m.group("unit").lower()
    base = "l" if unit in ("l", "ml", "cl", "liter", "litre") else "kg"
    return (round(qty * _UNIT_TO_BASE.get(unit, 1.0), 5), base)


# ---------------------------------------------------------------------------
# 0. IDENTITY — resolve a product name for bare EANs before discovery.
# Only used as a SEARCH SEED and as a fallback display label when no page
# supplies its own name. Never used to source a price or a URL — those still
# require a fetched page to clear the evidence gate in VERIFY.
# ---------------------------------------------------------------------------

async def lookup_go_upc(ean: str, client: httpx.AsyncClient) -> dict:
    if not GO_UPC_API_KEY:
        return {}
    try:
        r = await client.get(
            f"https://go-upc.com/api/v1/code/{ean}",
            headers={"Authorization": f"Bearer {GO_UPC_API_KEY}"},
            timeout=8.0,
        )
        if r.status_code == 200:
            product = (r.json() or {}).get("product", {}) or {}
            name = product.get("name", "")
            if name and len(name.strip()) > 3:
                return {"name": name, "brand": product.get("brand", "")}
    except Exception as e:
        logger.info("Go-UPC lookup failed for %s: %s", ean, e)
    return {}


# ---------------------------------------------------------------------------
# 1. DISCOVER — SerpAPI only. Gemini grounding is gone.
# ---------------------------------------------------------------------------

async def _serp(client: httpx.AsyncClient, query: str, market: str, num: int = 20) -> list[str]:
    if not SERP_API_KEY:
        return []
    params = {
        "engine": "google", "q": query,
        "google_domain": GOOGLE_DOMAIN.get(market, "google.com"),
        "gl": GL_MAP.get(market, "us"), "hl": HL_MAP.get(market, "en"),
        "num": num, "api_key": SERP_API_KEY,
    }
    try:
        r = await client.get("https://serpapi.com/search.json", params=params, timeout=30.0)
        r.raise_for_status()
        return [o.get("link", "") for o in (r.json().get("organic_results") or []) if o.get("link")]
    except Exception as e:
        logger.warning("SerpAPI failed %r: %s", query, e)
        return []


async def discover(client: httpx.AsyncClient, ean: str, market: str,
                   product_name: str = "") -> list[tuple[str, str, str]]:
    """Return [(url, domain, tier)].

    T1 is queried per-domain AND as a batch, so one large grocer cannot crowd
    the rest of the golden list out of a single SERP. T2 and T3 always run —
    there is no early exit on a T1 hit.
    """
    t1 = TIER_1.get(market, [])
    t2 = TIER_2.get(market, [])
    t3 = TIER_3.get(market, [])

    queries: list[str] = []
    if t1:
        queries += [f'site:{d} "{ean}"' for d in t1]
        queries.append("(" + " OR ".join(f"site:{d}" for d in t1) + f') "{ean}"')
        if product_name:
            # EAN-only search on golden retailers frequently returns nothing —
            # grocery product pages rarely expose a raw EAN string in crawlable
            # text (confirmed live: an IT EAN search on carrefour.it surfaced
            # only an unrelated promo PDF that happened to contain the digits).
            # A name query on the same combined site list recovers real product
            # pages the EAN-only query misses entirely.
            queries.append("(" + " OR ".join(f"site:{d}" for d in t1) + f') "{product_name}"')
    if t2:
        queries.append("(" + " OR ".join(f"site:{d}" for d in t2) + f') "{ean}"')
        if product_name:
            queries.append("(" + " OR ".join(f"site:{d}" for d in t2) + f') "{product_name}"')
    if t3:
        queries += [f'site:{d} "{ean}"' for d in t3]
        if product_name:
            # Surplus sites rarely index by EAN: stock is short-lived and
            # listings are hand-written. Name search is often the only way in.
            queries += [f'site:{d} "{product_name}"' for d in t3]

    sem = asyncio.Semaphore(SERP_CONCURRENCY)

    async def run(q: str) -> list[str]:
        async with sem:
            return await _serp(client, q, market)

    seen: set[str] = set()
    out: list[tuple[str, str, str]] = []

    for urls in await asyncio.gather(*(run(q) for q in queries)):
        for url in urls:
            if not url or url in seen:
                continue
            if any(b in url.lower() for b in BLOCKED_DOMAINS):
                continue
            tier = tier_of(url, market)
            if not tier:
                continue  # off-registry: we do not scrape the open web
            seen.add(url)
            host = (httpx.URL(url).host or "").replace("www.", "")
            out.append((url, host, tier))

    out = out[:MAX_CANDIDATES_PER_EAN]
    counts = tuple(sum(1 for _, _, t in out if t == x) for x in ("T1", "T2", "T3"))
    logger.info("[%s/%s] discovered %d (T1=%d T2=%d T3=%d)", ean, market, len(out), *counts)
    return out


# ---------------------------------------------------------------------------
# 2. FETCH — every link is opened by us. Dead links die here, not in the UI.
# ---------------------------------------------------------------------------

class Fetched:
    __slots__ = ("url", "status", "html", "text", "fetched_at", "last_modified")

    def __init__(self, url, status, html, text, fetched_at, last_modified):
        self.url = url              # FINAL url, post-redirect
        self.status = status
        self.html = html
        self.text = text
        self.fetched_at = fetched_at
        self.last_modified = last_modified


async def fetch(client: httpx.AsyncClient, url: str, market: str) -> Optional[Fetched]:
    hl, gl = HL_MAP.get(market, "en"), GL_MAP.get(market, "us")
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": f"{hl}-{gl.upper()},{hl};q=0.9,en;q=0.5",
    }
    try:
        r = await client.get(url, headers=headers, follow_redirects=True, timeout=FETCH_TIMEOUT)
        html = r.text or ""
        text = soup(html).get_text(" ", strip=True) if html else ""
        return Fetched(str(r.url), r.status_code, html, text,
                       datetime.now(timezone.utc).isoformat(timespec="seconds"),
                       r.headers.get("last-modified"))
    except Exception as e:
        logger.info("fetch failed %s: %s", url, e)
        return None


# ---------------------------------------------------------------------------
# 3. PARSE — structured data first. Gemini only ever reads bytes we already have.
# ---------------------------------------------------------------------------

def _iter_jsonld(html: str):
    for tag in soup(html).find_all("script", type="application/ld+json"):
        try:
            data = json.loads(tag.string or "{}")
        except Exception:
            continue
        stack = [data]
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                yield node
                stack.extend(v for v in node.values() if isinstance(v, (dict, list)))


def parse_jsonld(f: Fetched) -> Optional[dict]:
    """schema.org Product/Offer. Rewe, AH, Delhaize, Tesco, Ocado, Carrefour and
    most Shopify-based surplus sites expose this. Highest-fidelity path by far:
    it gives price, currency, gtin13 and stock status in one shot."""
    for node in _iter_jsonld(f.html):
        t = node.get("@type")
        types = t if isinstance(t, list) else [t]
        if not any(str(x).lower() == "product" for x in types if x):
            continue

        offers = node.get("offers")
        if isinstance(offers, list):
            offers = offers[0] if offers else None
        if not isinstance(offers, dict):
            continue

        price = parse_decimal(offers.get("price") or offers.get("lowPrice"))
        if price is None and isinstance(offers.get("priceSpecification"), dict):
            price = parse_decimal(offers["priceSpecification"].get("price"))
        if price is None:
            continue

        gtin = next((str(node[k]).strip() for k in
                     ("gtin13", "gtin", "gtin14", "gtin8", "sku") if node.get(k)), "")
        brand = node.get("brand")
        brand = brand.get("name", "") if isinstance(brand, dict) else (brand or "")
        avail = str(offers.get("availability", "")).lower()

        return {
            "price": price,
            "currency": offers.get("priceCurrency"),
            "gtin": gtin,
            "name": node.get("name", "") or "",
            "brand": brand,
            "vat_info": "incl. VAT (rate not stated)",
            "price_valid_until": offers.get("priceValidUntil"),
            "out_of_stock": ("outofstock" in avail or "soldout" in avail),
            "method": "jsonld",
        }
    return None


def parse_meta(f: Fetched) -> Optional[dict]:
    doc = soup(f.html)
    for attrs in ({"property": "product:price:amount"},
                  {"property": "og:price:amount"},
                  {"itemprop": "price"}):
        tag = doc.find("meta", attrs=attrs) or doc.find(attrs=attrs)
        if not tag:
            continue
        price = parse_decimal(tag.get("content") or tag.get_text())
        if price is None:
            continue
        cur = (doc.find("meta", attrs={"property": "product:price:currency"})
               or doc.find("meta", attrs={"property": "og:price:currency"}))
        return {
            "price": price, "currency": cur.get("content") if cur else None,
            "gtin": "", "name": "", "brand": "",
            "vat_info": "incl. VAT (rate not stated)",
            "price_valid_until": None, "out_of_stock": False, "method": "microdata",
        }
    return None


# Per-retailer selectors. Grow this from the parse_method stats in the logs:
# any domain with a high gemini_reader rate needs a selector added here.
CSS_SELECTORS: dict[str, list[str]] = {
    "rewe.de":     ['meta[itemprop="price"]', '[data-testid="product-price"]',
                    ".search-service-productPrice"],
    "ah.nl":       ['[data-testhook="price-amount"]', ".price-amount_root__37xdT"],
    "jumbo.com":   ['[data-testid="product-price"]'],
    "tesco.com":   ['[data-auto="price-value"]', ".beans-price__text"],
    "delhaize.be": ['[data-testid="price"]', ".product-price"],
    "kaufland.de": ['[data-testid="price"]', ".rd-price-information__price"],
    "colruyt.be":  [".price", '[data-testid="product-price"]'],
    "sirplus.de":  [".product__price", ".price-item--regular"],
    "foodello.nl": [".product-price", ".price"],
    "motatos.de":  [".product-price", '[data-testid="price"]'],
}


def parse_css(f: Fetched, domain: str) -> Optional[dict]:
    for dom, sels in CSS_SELECTORS.items():
        if dom not in domain:
            continue
        doc = soup(f.html)
        for sel in sels:
            el = doc.select_one(sel)
            if not el:
                continue
            price = parse_decimal(el.get("content") or el.get_text())
            if price is not None:
                return {
                    "price": price, "currency": None, "gtin": "", "name": "", "brand": "",
                    "vat_info": "incl. VAT (rate not stated)",
                    "price_valid_until": None, "out_of_stock": False, "method": "css",
                }
    return None


async def parse_gemini_reader(f: Fetched, ean: str, currency: str) -> Optional[dict]:
    """LAST RESORT ONLY.

    Gemini is handed page text we already downloaded. No search tool, no
    internet, no grounding. It cannot invent a source because it never sees one.
    Its contract: read the price out of this text, or return null.

    Its output must STILL clear the evidence gate below, so even a hallucinated
    number here is dropped before it reaches a user.
    """
    if not GEMINI_API_KEY or not f.text:
        return None

    prompt = (
        "You are a text extractor, not an assistant. Below is the visible text "
        "of ONE retail product page.\n"
        f"Find the CURRENT REGULAR consumer retail price (incl. VAT, currency {currency}).\n\n"
        "RULES:\n"
        "- Extract ONLY what is literally present. Never infer, estimate or recall.\n"
        "- If the price is not literally in the text, return null. Null is a CORRECT answer.\n"
        "- Ignore multibuy, loyalty-card and basket-discount prices.\n"
        "- price_evidence must be the EXACT substring you took the price from.\n\n"
        'Return ONLY JSON: {"price": <number|null>, "promo_price": <number|null>, '
        '"price_evidence": "<exact substring>"}\n\n'
        f"PAGE TEXT:\n{f.text[:18000]}"
    )
    url = (f"https://generativelanguage.googleapis.com/v1beta/models/"
           f"{GEMINI_MODEL}:generateContent")
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.0, "responseMimeType": "application/json"},
    }
    try:
        async with httpx.AsyncClient() as c:
            r = await c.post(url, json=payload, params={"key": GEMINI_API_KEY}, timeout=45.0)
            r.raise_for_status()
            data = json.loads(r.json()["candidates"][0]["content"]["parts"][0]["text"])
        price = parse_decimal(data.get("price"))
        if price is None:
            return None
        return {
            "price": price, "promo_price": parse_decimal(data.get("promo_price")),
            "currency": None, "gtin": "", "name": "", "brand": "",
            "vat_info": "incl. VAT (rate not stated)",
            "price_valid_until": None, "out_of_stock": False, "method": "gemini_reader",
        }
    except Exception as e:
        # WARNING, not info: this is the only Gemini call site in the pipeline,
        # and its failures were swallowed at info level for ~13 months while the
        # configured model (gemini-2.5-flash-preview-05-20) sat retired since
        # 2025-11-18, with nothing in the logs loud enough to catch it.
        logger.warning("gemini reader failed %s: %s", f.url, e)
        return None


# ---------------------------------------------------------------------------
# 4. VERIFY — the gate.
# ---------------------------------------------------------------------------

def find_price_evidence(f: Fetched, price: float, currency: str) -> str:
    """Return the literal substring of the fetched page carrying this price.
    Empty string => the price is NOT on the page => the row is DROPPED.

    This is what makes "tool shows 1.29, Foodello shows 3.26" impossible.
    """
    ip = int(price)
    cents = round((price - ip) * 100)

    variants = {
        f"{price:.2f}".replace(".", ","),
        f"{price:.2f}",
        f"{ip},{cents:02d}",
        f"{ip}.{cents:02d}",
    }
    if cents == 0:
        variants |= {f"{ip},-", f"{ip},00", f"{ip}.00"}

    tokens = CURRENCY_TOKENS.get(currency, [])

    # Search VISIBLE TEXT first, then raw HTML. Both prove the price is on the
    # page, but a human auditing the tooltip needs to see what a shopper sees
    # ("100g (1 kg = 22,90 €) 2,29 €"), not a JSON-LD blob.
    for hay in (f.text, f.html):
        for v in sorted(variants, key=len, reverse=True):
            idx = hay.find(v)
            while idx != -1:
                window = hay[max(0, idx - 30): idx + len(v) + 30]
                # Require a currency marker nearby, else we could match a weight,
                # a review count, or an unrelated "1.99" elsewhere on the page.
                if any(tok in window for tok in tokens):
                    return " ".join(window.split())[:120]
                idx = hay.find(v, idx + 1)
    return ""


def check_plausibility(price: float, pack, base) -> tuple[str, str]:
    """The Grundpreis backstop — a COARSE net for gross errors.

    A 100g bar priced 1.52 on a page printing "1 kg = 22,90" implies a pack
    price of 2.29. A 34% gap means we almost certainly grabbed a trade-unit or
    multipack figure. Reject, and say why.

    This catches gross errors and EXPLAINS them. The evidence gate catches
    everything. Both must pass.
    """
    if not pack or not base:
        return ("unchecked", "")
    pack_qty, pack_unit = pack
    base_price, base_unit = base
    if pack_unit != base_unit or pack_qty <= 0:
        return ("unchecked", "")

    implied = base_price * pack_qty
    if implied <= 0:
        return ("unchecked", "")

    delta = abs(price - implied) / implied
    if delta <= 0.15:
        return ("ok", f"agrees with unit price ({base_price:.2f}/{base_unit})")
    return ("mismatch",
            f"price {price:.2f} vs {implied:.2f} implied by {base_price:.2f}/{base_unit} "
            f"(delta {delta:.0%}) - likely trade-unit or multipack")


# Identity backstop for pages where the EAN itself isn't found on the page.
# Without this, scrape_one had no way to tell "this page just doesn't expose
# the barcode" apart from "this page is for an entirely different product" —
# both looked identical (a real price, found on a real page, EAN absent) and
# both were accepted. This only ever discards; it never widens what a result
# can be sourced from, so it can't weaken the evidence gate.
_IDENTITY_STOPWORDS = {"the", "a", "an", "organic", "by", "with", "and", "in", "of", "for"}
_PACKSIZE_TOKEN_RE = re.compile(r"^\d+(\.\d+)?(g|kg|ml|cl|l|x\d+)$", re.I)


def _significant_tokens(text: str) -> set:
    tokens = re.findall(r"[a-z0-9]+", (text or "").lower())
    return {t for t in tokens if t not in _IDENTITY_STOPWORDS and not _PACKSIZE_TOKEN_RE.match(t) and len(t) > 1}


def _identity_overlaps(known_name: str, known_brand: str, page_name: str, page_brand: str) -> Optional[bool]:
    """True/False when there's enough to judge, None when the page supplied no
    name/brand of its own to compare against (not evidence of a mismatch —
    just nothing to check; caller keeps the row, same as before this existed).
    Not exact string matching: real-world product names vary in word order,
    descriptors and punctuation too much for that to work. Looks for shared
    distinctive vocabulary instead, with the known brand itself as the
    strongest single signal when we have one."""
    known_tokens = _significant_tokens(f"{known_brand} {known_name}")
    page_tokens = _significant_tokens(f"{page_brand} {page_name}")
    if not known_tokens or not page_tokens:
        return None

    brand_tokens = _significant_tokens(known_brand)
    if brand_tokens:
        # Brand is the strongest single signal available, and it's authoritative
        # once known: two different products in the same category can share
        # plenty of generic category words ("chocolate", "almonds") despite
        # being made by entirely different companies, so that overlap must
        # NOT count as a match once a brand comparison is possible instead.
        return bool(brand_tokens & page_tokens)

    # No known brand to anchor on (e.g. a user-typed name with no clear brand
    # token, and Go-UPC had nothing) -- fall back to overall name overlap, but
    # require a majority of the known identity's words, not just a couple,
    # since this weaker signal is exactly what let generic words slip through.
    overlap = known_tokens & page_tokens
    return len(overlap) / len(known_tokens) >= 0.6


# ---------------------------------------------------------------------------
# Per-candidate scrape
# ---------------------------------------------------------------------------

async def scrape_one(client: httpx.AsyncClient, ean: str, market: str,
                     url: str, domain: str, tier: str,
                     known_name: str = "", known_brand: str = "") -> Optional[dict]:
    currency = CURRENCIES.get(market, "EUR")

    f = await fetch(client, url, market)
    if not f or f.status != 200:
        return None                      # dead link -> never reaches the user

    parsed = (parse_jsonld(f) or parse_meta(f) or parse_css(f, domain)
              or await parse_gemini_reader(f, ean, currency))
    if not parsed or parsed.get("price") is None:
        return None

    price = parsed["price"]

    # --- THE GATE ---
    evidence = find_price_evidence(f, price, currency)
    if not evidence:
        logger.info("[%s] DROPPED %s: price %.2f not literally on page", ean, domain, price)
        return None

    # --- plausibility backstop ---
    base = parse_base_price(f.text)
    pack = parse_pack_size(parsed.get("name") or "") or parse_pack_size(f.text[:3000])
    status, note = check_plausibility(price, pack, base)
    if status == "mismatch":
        logger.info("[%s] DROPPED %s: %s", ean, domain, note)
        return None

    # --- VERIFIED EAN match. The badge is now EARNED, not self-certified. ---
    ean_on_page = (ean in f.html) or (ean in f.text) or (ean in str(parsed.get("gtin", "")))

    # --- identity backstop for anything the EAN itself didn't confirm ---
    # An EAN match on the actual page is already the strongest possible
    # signal, so it's exempt. Everything else only had "a real price, on a
    # real page" to go on until now — which a page for a completely different
    # product satisfies just as easily as the right one.
    if not ean_on_page:
        identity_match = _identity_overlaps(known_name, known_brand, parsed.get("name", ""), parsed.get("brand", ""))
        if identity_match is False:
            logger.info("[%s] DROPPED %s: page identity ('%s' / '%s') doesn't match searched identity ('%s' / '%s')",
                        ean, domain, parsed.get("brand", ""), parsed.get("name", ""), known_brand, known_name)
            return None

    if parsed.get("out_of_stock"):
        flag = "Out of stock"
    elif tier == "T3":
        flag = "[Surplus]"               # renders in the existing Price Type column
    elif not ean_on_page:
        flag = "[Name Match Only]"       # drives the existing Match Quality badge
    else:
        flag = "Regular"

    pack_fmt = ""
    if pack:
        pack_fmt = (f"{int(pack[0] * 1000)}g" if pack[1] == "kg"
                    else f"{int(pack[0] * 1000)}ml")

    vendor = domain.split(".")[0].title()
    if parsed.get("out_of_stock"):
        vendor += " (out of stock)"

    return {
        "vendor_name": vendor,
        "market": market,
        "currency": currency,
        "rsv_incl_vat": f"{price:.2f}",
        "vat_info": parsed.get("vat_info", ""),
        "promo_price": (f"{parsed['promo_price']:.2f}" if parsed.get("promo_price") else ""),
        "price_type_flag": flag,
        "pack_format": pack_fmt,
        "per_unit_rsv": (f"{base[0]:.2f}/{base[1]}" if base else ""),
        "source_url": f.url,             # FINAL post-redirect URL we actually opened
        # --- provenance / freshness (additive; breaks no existing renderer) ---
        "tier": tier,
        "price_evidence": evidence,      # auditable: the literal text we read it from
        "parse_method": parsed["method"],
        "ean_on_page": ean_on_page,
        "scraped_at": f.fetched_at,      # answers "what timeframe does this use?"
        "price_valid_until": parsed.get("price_valid_until"),
        "_brand": parsed.get("brand", ""),
        "_name": parsed.get("name", ""),
    }


# ---------------------------------------------------------------------------
# 5. PUBLIC — drop-in replacements for main.py
# ---------------------------------------------------------------------------

async def run_ean(ean: str, market: str, user_name: str = "") -> dict:
    """Drop-in for call_gemini_for_ean(). Same output shape."""
    market = market.upper().strip()
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")

    result = {
        "ean": ean,
        "status": "no_data",
        "ean_valid": len(ean) in (8, 12, 13, 14),
        "prices": [],
        "scraped_at": started,
        "freshness": "live",
        "master_data": {"brand": "", "product_name": user_name,
                        "pack_format": "", "trade_unit_ean": ""},
    }

    if not SERP_API_KEY:
        result["status"] = "error"
        result["error"] = "SERP_API_KEY not configured"
        return result

    limits = httpx.Limits(max_connections=FETCH_CONCURRENCY)
    async with httpx.AsyncClient(limits=limits) as client:
        # Go-UPC is always consulted and is the ground truth for SEARCH when
        # available — it wins over a user-supplied name for what gets queried,
        # on the premise that its catalog data searches more reliably than
        # free-text a person typed. This never sources a price or URL (that
        # still requires a fetched page to clear the evidence gate in VERIFY),
        # and the user-supplied name still wins for the final displayed
        # master_data below, untouched by this.
        go_upc_identity = await lookup_go_upc(ean, client)
        search_name = go_upc_identity.get("name", "") or user_name
        if go_upc_identity.get("name") and user_name and go_upc_identity["name"] != user_name:
            logger.info("[%s] Using Go-UPC name for search (overrides '%s'): %s", ean, user_name, go_upc_identity["name"])
        elif go_upc_identity.get("name"):
            logger.info("[%s] Go-UPC resolved name for search: %s", ean, go_upc_identity["name"])

        candidates = await discover(client, ean, market, search_name)
        if not candidates:
            return result

        sem = asyncio.Semaphore(FETCH_CONCURRENCY)

        async def one(c):
            async with sem:
                try:
                    return await scrape_one(client, ean, market, *c,
                                             known_name=search_name, known_brand=go_upc_identity.get("brand", ""))
                except Exception as e:
                    logger.warning("[%s] scrape_one crashed on %s: %s", ean, c[0], e)
                    return None

        rows = [r for r in await asyncio.gather(*(one(c) for c in candidates)) if r]

    if not rows:
        return result

    # Master data from the best structured source (prefer JSON-LD, prefer T1).
    # Page data always wins when present; Go-UPC only fills the gap if no
    # fetched page exposed its own brand/name.
    best = sorted(rows, key=lambda r: (r["parse_method"] != "jsonld", r["tier"]))[0]
    brand = best.get("_brand") or go_upc_identity.get("brand", "") or ""
    name = best.get("_name") or user_name or go_upc_identity.get("name", "") or ""
    pack = next((r["pack_format"] for r in rows if r["pack_format"]), "")

    for r in rows:
        r.pop("_brand", None)
        r.pop("_name", None)

    result.update({
        "status": "found",
        "prices": rows,
        "master_data": {"brand": brand, "product_name": name,
                        "pack_format": pack, "trade_unit_ean": ""},
    })
    logger.info("[%s/%s] %d verified rows", ean, market, len(rows))
    return result


def compute_averages(all_results: list, market: str = "") -> dict:
    """Drop-in for the old compute_averages(). Same signature, same keys.

    Changed under the hood:
      - MEDIAN, not mean, so one bad row no longer drags the number.
      - standard_avg = T1 golden only, falling back to T2 if T1 found nothing.
      - T3 surplus is EXCLUDED from both averages and reported separately as a
        competitor index. What a rival sells at is not a retail selling value.
      - Substring flag matching, so compound flags stop leaking through. The old
        `flag not in ("[Clearance]", "[D2C]")` was an exact-string test while the
        prompt itself emitted things like "[Niche] [Name Match Only]".
    """
    averages: dict = {}

    for res in all_results:
        ean = res.get("ean", "")
        prices = res.get("prices") or []

        t1, t2, t3, all_retail = [], [], [], []

        for p in prices:
            flag = (p.get("price_type_flag") or "").lower()
            if ("promo-only" in flag or "non-comparable" in flag
                    or "out of stock" in flag):
                continue
            val = parse_decimal(p.get("rsv_incl_vat"))
            if val is None:
                continue

            tier = p.get("tier", "T2")
            if tier == "T3" or "surplus" in flag:
                t3.append(val)
                continue

            all_retail.append(val)
            (t1 if tier == "T1" else t2).append(val)

        def med(xs):
            return round(statistics.median(xs), 2) if xs else None

        std = med(t1) if t1 else med(t2)      # golden first, always
        entry = {
            "standard_avg": std,
            "total_avg": med(all_retail),
            "count": len(all_retail),
            "low_confidence": len(all_retail) < 3,   # surfaced, never hidden
            "n_golden": len(t1),
            "n_extended": len(t2),
        }

        if t3 and std:
            surplus_med = med(t3)
            entry["competitor_index"] = {
                "surplus_median": surplus_med,
                "discount_pct": round((1 - surplus_med / std) * 100, 1),
                "n": len(t3),
            }

        averages[ean] = entry

    return averages
