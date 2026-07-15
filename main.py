import os
import re
import json
import uuid
import asyncio
import logging
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel

# --- Logging ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("price-scraper")

# --- Configuration ---
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash-preview-05-20")
EAN_SEARCH_TOKEN = os.getenv("EAN_SEARCH_TOKEN", "")
SERP_API_KEY = os.getenv("SERP_API_KEY", "")
GO_UPC_API_KEY = os.getenv("GO_UPC_API_KEY", "")

try:
    from google import genai
    from google.genai import types
    HAS_SDK = True
    logger.info("google-genai SDK loaded")
except ImportError:
    HAS_SDK = False
    logger.info("google-genai SDK not found, using REST API")

app = FastAPI()

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ---------------------------------------------------------------------------
# In-memory job store
# ---------------------------------------------------------------------------
JOBS: dict = {}
# Job structure:
# {
#   "job_id": str,
#   "market": str,
#   "currency": str,
#   "total": int,
#   "completed": int,
#   "status": "running" | "done" | "error",
#   "results": list[dict],       # appended as each EAN completes
#   "averages": dict,            # recomputed after each completion
# }


@app.get("/")
async def read_index():
    return FileResponse("static/index.html")


class ScrapeRequest(BaseModel):
    market: str
    eans: list[str]
    product_names: dict[str, str] = {}


# --- Golden Website Registry ---
GOLDEN_SITES = {
    "FR":    ["carrefour.fr", "auchan.fr", "coursesu.com", "intermarche.com", "monoprix.fr", "franprix.fr"],
    "UK":    ["tesco.com", "sainsburys.co.uk", "asda.com", "morrisons.com", "iceland.co.uk", "waitrose.com", "trolley.co.uk"],
    "NL":    ["ah.nl", "jumbo.com", "plus.nl", "dirk.nl", "vomar.nl"],
    "BE":    ["delhaize.be", "colruyt.be", "carrefour.be", "ah.be"],
    "DE_AT": ["rewe.de", "edeka.de", "kaufland.de", "dm.de", "rossmann.de", "billa.at", "spar.at", "hofer.at", "gurkerl.at"],
    "DK":    ["nemlig.com", "bilkatogo.dk", "rema1000.dk", "netto.dk"],
    "IT":    ["carrefour.it", "conad.it", "esselunga.it", "coop.it"],
    "ES":    ["carrefour.es", "mercadona.es", "dia.es", "alcampo.es"],
    "PL":    ["carrefour.pl", "auchan.pl", "biedronka.pl"],
}

CURRENCIES = {
    "FR": "EUR", "NL": "EUR", "BE": "EUR", "DE_AT": "EUR", "IT": "EUR",
    "ES": "EUR", "UK": "GBP", "DK": "DKK", "PL": "PLN",
}

# Price-comparison / aggregator sites, deliberately searched per market so a retailer's
# price can be recovered (and honestly labeled per Rule C) even when the retailer's own
# page snippet doesn't carry a price. Never treated as identity/golden sources.
COMPARISON_SITES = {
    "FR":    ["idealo.fr", "leguide.com", "twenga.fr"],
    "UK":    ["idealo.co.uk", "pricerunner.com"],
    "NL":    ["beslist.nl", "vergelijk.nl", "kieskeurig.nl"],
    "BE":    ["vergelijk.be", "tweakers.net"],
    "DE_AT": ["idealo.de", "check24.de", "billiger.de", "geizhals.at", "preisrunter.de", "supermarktcheck.de"],
    "DK":    ["pricerunner.dk", "prisjagt.dk"],
    "IT":    ["idealo.it", "trovaprezzi.it"],
    "ES":    ["idealo.es", "kelkoo.es"],
    "PL":    ["ceneo.pl", "skapiec.pl"],
}

LOCAL_MARKETS = {
    "DE_AT": {"DE", "AT"}, "FR": {"FR"}, "UK": {"UK"}, "NL": {"NL"},
    "BE": {"BE"}, "IT": {"IT"}, "ES": {"ES"}, "PL": {"PL"}, "DK": {"DK"},
}


# ---------------------------------------------------------------------------
# EAN-Search.org
# ---------------------------------------------------------------------------
async def lookup_ean_search(ean: str, client: httpx.AsyncClient) -> dict:
    if not EAN_SEARCH_TOKEN:
        return {}
    try:
        url = f"https://api.ean-search.org/api?token={EAN_SEARCH_TOKEN}&op=barcode-lookup&ean={ean}&format=json"
        res = await client.get(url, timeout=8.0)
        if res.status_code == 200:
            data = res.json()
            if data and isinstance(data, list) and len(data) > 0 and "error" not in data[0]:
                item = data[0]
                name = item.get("name", "")
                garbage = ["upc lookup", "ninguno", "lookup ", "barcode", "unknown product", "#####"]
                if name and len(name.strip()) > 3 and not any(g in name.lower() for g in garbage):
                    logger.info(f"[{ean}] EAN-Search found: {name}")
                    return {"name": name, "brand": item.get("brand", ""), "category": item.get("categoryName", ""), "image": item.get("image", "")}
    except Exception as e:
        logger.warning(f"[{ean}] EAN-Search failed: {e}")
    return {}


# ---------------------------------------------------------------------------
# Go-UPC
# ---------------------------------------------------------------------------
async def lookup_go_upc(ean: str, client: httpx.AsyncClient) -> dict:
    if not GO_UPC_API_KEY:
        return {}
    try:
        url = f"https://go-upc.com/api/v1/code/{ean}"
        headers = {"Authorization": f"Bearer {GO_UPC_API_KEY}"}
        res = await client.get(url, headers=headers, timeout=8.0)
        if res.status_code == 200:
            data = res.json()
            product = data.get("product", {}) or {}
            name = product.get("name", "")
            if name and len(name.strip()) > 3:
                logger.info(f"[{ean}] Go-UPC found: {name}")
                return {"name": name, "brand": product.get("brand", ""), "category": product.get("category", ""), "image": product.get("imageUrl", "")}
    except Exception as e:
        logger.warning(f"[{ean}] Go-UPC failed: {e}")
    return {}


# ---------------------------------------------------------------------------
# SerpAPI
# ---------------------------------------------------------------------------
BLOCKED_DOMAINS = ["amazon.", "ebay.", "google.", "bing.", "youtube.", "facebook.", "instagram."]
GL_MAP = {"UK": "uk", "FR": "fr", "DE_AT": "de", "NL": "nl", "BE": "be", "IT": "it", "ES": "es", "PL": "pl", "DK": "dk"}


async def _serp_query(query: str, gl: str, client: httpx.AsyncClient, ean: str, num: int = 10) -> list:
    try:
        params = {"q": query, "gl": gl, "api_key": SERP_API_KEY, "num": num}
        res = await client.get("https://serpapi.com/search", params=params, timeout=15.0)
        if res.status_code == 200:
            data = res.json()
            results = []
            for r in data.get("organic_results", []):
                url = r.get("link", "")
                if url and not any(b in url for b in BLOCKED_DOMAINS):
                    results.append({"url": url, "title": r.get("title", ""), "snippet": r.get("snippet", "")})
            return results
    except Exception as e:
        logger.warning(f"[{ean}] SerpAPI query failed '{query[:60]}': {e}")
    return []


async def serp_discover_urls(ean: str, market: str, product_name: str, client: httpx.AsyncClient) -> dict:
    if not SERP_API_KEY:
        return {"phase1": [], "phase2": [], "phase3": [], "phase4": []}
    market_upper = market.upper()
    golden = GOLDEN_SITES.get(market_upper, [])
    gl = GL_MAP.get(market_upper, "us")
    local_set = LOCAL_MARKETS.get(market_upper, {market_upper})
    seen_urls = set()

    def dedup(results):
        out = []
        for r in results:
            if r["url"] not in seen_urls:
                seen_urls.add(r["url"])
                out.append(r)
        return out

    phase1_tasks = [_serp_query(f'site:{site} "{ean}"', gl, client, ean) for site in golden]
    if golden:
        combined = " OR ".join([f"site:{s}" for s in golden])
        phase1_tasks.append(_serp_query(f'({combined}) "{ean}"', gl, client, ean))
    phase1_raw = []
    for batch in await asyncio.gather(*phase1_tasks):
        phase1_raw.extend(batch)
    phase1 = dedup(phase1_raw)

    phase2_tasks = [_serp_query(f'"{ean}"', gl, client, ean, num=10)]
    if product_name:
        phase2_tasks.append(_serp_query(f'"{product_name}" price', gl, client, ean, num=10))
    comparison = COMPARISON_SITES.get(market_upper, [])
    if comparison:
        combined_comparison = " OR ".join([f"site:{s}" for s in comparison])
        phase2_tasks.append(_serp_query(f'({combined_comparison}) "{ean}"', gl, client, ean, num=10))
        if product_name:
            phase2_tasks.append(_serp_query(f'({combined_comparison}) "{product_name}"', gl, client, ean, num=10))
    phase2_raw = []
    for batch in await asyncio.gather(*phase2_tasks):
        phase2_raw.extend(batch)
    phase2 = dedup(phase2_raw)

    phase3_tasks = []
    if product_name:
        phase3_tasks.append(_serp_query(f'"{product_name}" buy online', gl, client, ean, num=10))
        phase3_tasks.append(_serp_query(f'"{ean}" OR "{product_name}" specialist retailer', gl, client, ean, num=10))
    phase3_raw = []
    for batch in await asyncio.gather(*phase3_tasks):
        phase3_raw.extend(batch)
    phase3 = dedup(phase3_raw)

    phase4_tasks = [_serp_query(f'"{ean}"', "us", client, ean, num=10)]
    if product_name:
        phase4_tasks.append(_serp_query(f'"{product_name}" price buy', "us", client, ean, num=10))
    phase4_raw = []
    for batch in await asyncio.gather(*phase4_tasks):
        phase4_raw.extend(batch)
    phase4 = []
    for r in phase4_raw:
        if r["url"] not in seen_urls:
            is_local = any(frag in r["url"] for frag in _local_domain_fragments(local_set))
            if not is_local:
                seen_urls.add(r["url"])
                phase4.append(r)

    total = len(phase1) + len(phase2) + len(phase3) + len(phase4)
    logger.info(f"[{ean}] SerpAPI: P1={len(phase1)} P2={len(phase2)} P3={len(phase3)} P4={len(phase4)} total={total}")
    return {"phase1": phase1, "phase2": phase2, "phase3": phase3, "phase4": phase4}


def _local_domain_fragments(local_set):
    tld_map = {"UK": [".co.uk", ".uk"], "DE": [".de"], "AT": [".at"], "FR": [".fr"],
               "NL": [".nl"], "BE": [".be"], "IT": [".it"], "ES": [".es"], "PL": [".pl"], "DK": [".dk"]}
    fragments = []
    for m in local_set:
        fragments.extend(tld_map.get(m.upper(), []))
    return fragments


async def serp_recover_url(vendor_name: str, product_name: str, ean: str, market: str, client: httpx.AsyncClient) -> str:
    if not SERP_API_KEY or not vendor_name:
        return ""
    gl = GL_MAP.get(market.upper(), "us")
    queries = [
        f'site:{_vendor_to_domain(vendor_name)} "{ean}"',
        f'site:{_vendor_to_domain(vendor_name)} "{product_name}"' if product_name else "",
        f'"{vendor_name}" "{ean}" price',
    ]
    for query in queries:
        if not query:
            continue
        results = await _serp_query(query, gl, client, ean, num=3)
        if results:
            return results[0]["url"]
    return ""


def _vendor_to_domain(vendor_name: str) -> str:
    name = vendor_name.lower().split("(")[0].strip()
    return name.replace(" ", "").replace("'", "").replace("&", "and")


# ---------------------------------------------------------------------------
# Prompt builder
# ---------------------------------------------------------------------------
def build_scrape_prompt(ean: str, market: str, user_name: str = "", ean_identity_sources: dict = None, serp_phase_urls: dict = None) -> str:
    market_upper = market.upper()
    golden = GOLDEN_SITES.get(market_upper, [])
    golden_str = ", ".join(golden)
    currency = CURRENCIES.get(market_upper, "unknown")
    local_set = LOCAL_MARKETS.get(market_upper, {market_upper})
    market_label = "DE and AT (Germany and Austria combined)" if market_upper == "DE_AT" else market_upper

    identity_block = ""
    ean_identity_sources = ean_identity_sources or {}
    matched_sources = {src: data for src, data in ean_identity_sources.items() if data}
    if matched_sources:
        entries = "\n".join(
            f"  [{src}]\n    Name:  {data.get('name', '')}\n    Brand: {data.get('brand', '')}"
            for src, data in matched_sources.items()
        )
        agree_note = (
            "\n  Two or more databases returned this identity — treat it as strongly confirmed."
            if len(matched_sources) > 1 else ""
        )
        identity_block = f"""
CONFIRMED IDENTITY FROM EAN DATABASE(S):
{entries}
  Use this as your starting point for LOCKED_BRAND and LOCKED_SIZE.{agree_note}
"""

    user_name_block = ""
    if user_name:
        user_name_block = f"""
USER-SUPPLIED PRODUCT NAME: "{user_name}"
The user has provided this product name (and optionally weight) for EAN {ean}.
Use it as LOCKED_NAME regardless of what databases return.
Use the databases only to confirm LOCKED_BRAND and LOCKED_SIZE.
If the database name differs from the user-supplied name, the user-supplied name takes priority.
"""

    serp_block = ""
    if serp_phase_urls:
        def fmt_urls(phase_list):
            if not phase_list:
                return "  (none found)"
            return "\n".join(
                f"  - {r['url']}\n    title:   {r['title'][:100]}\n    snippet: {r.get('snippet', '')[:200]}"
                for r in phase_list[:15]
            )
        serp_block = f"""
LIVE RETAILER RESULTS FROM REAL-TIME SEARCH — this is your ONLY source of retailer data.
You have no browsing or search tool of your own. You cannot visit these URLs or fetch their live content.
Extract prices ONLY from the title/snippet text shown below for each entry.
DO NOT fabricate a price, and DO NOT use general/training knowledge to guess a price — if no price is
visible in the snippet text for an entry, do not record a price for it (you may still note the entry
exists, but leave rsv_incl_vat empty rather than inventing a number).

Phase 1 — Golden retailer pages:
{fmt_urls(serp_phase_urls.get('phase1', []))}

Phase 2 — Extended national retailer pages:
{fmt_urls(serp_phase_urls.get('phase2', []))}

Phase 3 — Niche / D2C / specialist pages:
{fmt_urls(serp_phase_urls.get('phase3', []))}

Phase 4 — Cross-border / global pages (record original currency and country):
{fmt_urls(serp_phase_urls.get('phase4', []))}
"""

    return f"""You are a precision price-scraping agent. Your task is to find current retail prices for EAN barcode {ean} in market {market_label} (currency: {currency}).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 0 — MANDATORY IDENTITY LOCK (do this FIRST, before any price search)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Before searching for prices, you MUST establish what product this EAN belongs to.
You have NO search or browsing tool — every fact available to you is already provided in this prompt.
Work through these identity sources IN ORDER. Do not stop until you reach one that succeeds, or exhaust all three.

SOURCE 1 — EAN database lookup (EAN-Search.org and Go-UPC, queried directly, not via web search):
{identity_block if identity_block else "  (no match returned by either EAN database for this EAN)"}
SOURCE 2 — user-supplied name:
{user_name_block if user_name_block else "  (no product name was supplied by the user)"}
SOURCE 3 — live retailer search results already fetched below:
  The entries in Phase 1-4 below were fetched by searching for the literal EAN "{ean}" (and, where available,
  the product name) on retailer sites. If the EAN "{ean}" appears verbatim in the URL, title, or snippet text
  of any Phase 1 or Phase 2 entry, that entry is itself sufficient identity confirmation (this is Rule A —
  exact EAN match). Use its title/snippet text to derive LOCKED_BRAND, LOCKED_NAME, and LOCKED_SIZE. You do
  NOT need a database or user-supplied name if this source succeeds.
{serp_block if serp_block else "  (no live retailer results were pre-fetched for this EAN)"}

From whichever source succeeds first, extract and lock in:
  LOCKED_BRAND     = exact brand name (from databases, user input, or a matched retailer entry)
  LOCKED_NAME      = user-supplied name if provided, otherwise exact product name from the source that matched
  LOCKED_SIZE      = exact pack size / weight / volume (from databases, user input, or a matched retailer entry)
  LOCKED_TRADE_EAN = trade unit / case EAN (GTIN-14 or outer barcode) if found, otherwise empty string

CRITICAL: Only set ean_valid = false and return status "no_data" immediately if ALL THREE sources above
(EAN database, user-supplied name, live retailer search results) fail to establish a product identity.
Do not bail out after checking only one or two sources — work through all three first. Do not attempt to
identify the product from general/training knowledge alone — that risks locking the wrong product.

A WRONG PRODUCT IS A CRITICAL FAILURE. Returning no_data is always preferable to returning prices for the wrong product.
You must confirm: "EAN {ean} = [LOCKED_BRAND] [LOCKED_NAME] [LOCKED_SIZE]" before continuing.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 1 — PRICE EXTRACTION (only after identity is locked)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
You have NO search or browsing tool. The LIVE RETAILER RESULTS block above (Phase 1-4, already fetched via
real-time search) is your ONLY source of retailer data — review every entry in it using ONLY the confirmed
LOCKED_BRAND + LOCKED_NAME + LOCKED_SIZE. Do not search, browse, or recall prices from general knowledge.

PHASE 1 — GOLDEN WEBSITES ({golden_str}):
This list of golden sites is a search TARGET, not a guarantee of results — it tells you which sites were
searched, not which sites have this product. Review every Phase 1 entry above. Apply MATCHING RULES below;
record a price row only where a price is visible in that entry's title/snippet text. If a golden site named
above does NOT appear in any Phase 1-4 entry below, that means no data was found for it — do NOT create a row
for it anyway. A well-known retailer's name being on this list is never, by itself, evidence of a price.

PHASE 2 — EXTENDED RETAILERS:
Review every Phase 2 entry above (national grocery chains, health food stores, pet stores, specialist
retailers in {market_label}). EXCLUDE: Amazon marketplace, eBay random sellers, Bol.com third-party.

PHASE 3 — NICHE / CLEARANCE / D2C:
Review every Phase 3 entry above (specialist retailers, brand D2C sites, clearance grocers in {market_label}).
Flag appropriately as [Niche], [Clearance], or [D2C].

PHASE 4 — GLOBAL CROSS-BORDER:
Review every Phase 4 entry above (international retailers, no market restriction).
EXCLUDE from Phase 4: any retailer already captured in Phases 1-3, and any retailer in these local markets: {', '.join(local_set)}.
For each Phase 4 result:
  - Record the original local price as found — do NOT convert currencies
  - Record the actual local currency in the currency field (e.g. "EUR", "GBP", "PLN", "DKK")
  - Record the actual country where the price was found in the market field (e.g. "DE", "FR", "NL", "UK")
  - Flag all Phase 4 results as [Cross-border]
  - Apply all standard matching rules and BLOCKED SOURCES rule
Do NOT duplicate results already captured in Phases 1-3.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
MATCHING RULES — apply to EVERY result before including it
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Rule A — Explicit EAN: The exact EAN {ean} AND the price must both be visible in the same title/snippet text entry.
Rule B — Double Match: If EAN not visible, ALL THREE must match exactly: Brand = LOCKED_BRAND, Pack size = LOCKED_SIZE, Product name = LOCKED_NAME.
Rule C — Aggregator/Comparison Sites: A single search-result entry may be a price-comparison or aggregator site
(e.g. idealo.de, check24.de, supermarktcheck.de, billiger.de, geizhals.at, Google Shopping) whose snippet text
lists several retailers and prices under one URL. If source_url's domain is NOT the retailer's own site, you
MUST make that explicit: set vendor_name to "<Retailer Name> (via <aggregator domain>)", e.g.
"Rewe (via supermarktcheck.de)". NEVER present a retailer name with an aggregator's source_url as if that URL
were the retailer's own page — the vendor_name and the actual domain of source_url must be honestly consistent.

DISCARD any result that fails both Rule A and Rule B.
DISCARD any result where product name or brand does not match LOCKED_BRAND / LOCKED_NAME.
Results matched by name only (not EAN) must be flagged [Name Match Only].
source_url MUST be copied character-for-character from the entry's URL above — never a guessed, constructed,
retyped, or assumed retailer homepage/product URL, and never a URL edited or "cleaned up" from what's shown.
If you cannot find an exact URL string in the entries above for a given price, leave source_url empty rather
than approximating one.
The product name, price, and source_url must all come from the same entry's title/snippet text.
BLOCKED SOURCES: Do NOT include results from Amazon (any domain) or eBay (any domain). Discard entirely.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PRICE RULES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
- Regular/base consumer price including VAT only.
- FORBIDDEN: 2-for-X, 3-for-X, loyalty-only, basket discounts, guessed prices.
- If ONLY a promo price exists: leave rsv_incl_vat empty, set price_type_flag to "Promo-only".
- "Was" prices count as regular price.
- rsv_incl_vat and per_unit_rsv are INDEPENDENT — always report rsv_incl_vat whenever the actual pack price is
  visible, even if you have no way to compute a per-unit price from it (e.g. the page only shows a per-liter/
  per-kg reference price, not a per-100g/ml one). Never leave rsv_incl_vat empty just because a per-unit figure
  is unclear or missing.
- Leave per_unit_rsv as an empty string always — do NOT calculate it yourself. The application computes both a
  per-100g/ml and a per-1kg/1L price automatically from rsv_incl_vat and pack_format; your job is only to
  report those two fields (the actual price and the pack size) as accurately as possible.
- Out of stock but price visible: include with vendor_name like "Retailer (Out of stock)". Only use this when
  a price is ALSO explicitly visible in the same entry — if stock status is the only thing shown, with no
  number, DISCARD the row rather than inventing a price to go with it.
- Login/account-gated price: if the snippet indicates the price requires signing in or a membership (e.g.
  "Sign in for price", "Login to see price", "Preis nach Anmeldung", "Mitgliederpreis") DISCARD the row — do
  not guess what the logged-in price might be.
- Unavailable/discontinued: if the snippet indicates the product is no longer available, discontinued, or
  not found (e.g. "not available", "nicht verfügbar", "product not found", "currently unavailable") with no
  price shown, DISCARD the row.
- Do not rely on brand recognition or general/training knowledge of what a retailer "usually" charges for this
  product, even for large well-known chains. Every price must trace back to an explicit number that literally
  appears in a specific entry's title/snippet text above — not an assumption based on the retailer's identity.
- Every row MUST have rsv_incl_vat non-empty, OR promo_price non-empty (per the Promo-only rule above). A row
  with BOTH fields empty carries no price information and must be DISCARDED — do not include a row just to
  confirm a retailer stocks the product if you can't also report what it costs there.
- Cross-check against any price range/history stated in the SAME entry: price-tracking and comparison sites
  often show a period low/average/high alongside the "current" price (e.g. "Laagst €3,49. Gemiddeld €5,50.
  Hoogst €5,79." followed later by a current price for a specific retailer). If the current price you are
  about to report falls far outside that stated range, it is more likely a stale or garbled snippet fragment
  than a real current price — DISCARD the row rather than reporting an outlier that contradicts data in the
  same piece of text you got it from.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
FINAL CHECK — before writing the output, re-verify each row in your prices list
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
For every row you are about to include, confirm ALL of the following, and drop the row if any fail:
  1. Its source_url is an exact character-for-character copy of a URL that appears in the entries above.
  2. Its rsv_incl_vat or promo_price is a number that literally appears in that same entry's title/snippet text.
  3. You did not add it merely because the retailer is well-known or listed as a golden site — real matching
     entry text backs it up.
  4. If that same entry also states a price range/history for this product, your reported price is NOT far
     outside that range — if it is, discard the row instead of keeping an outlier.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
OUTPUT
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Return ONLY a valid JSON object. NO markdown, NO code blocks, NO explanation before or after.

{{
  "ean": "{ean}",
  "master_data": {{
    "brand": "LOCKED_BRAND or empty string",
    "product_name": "LOCKED_NAME or empty string",
    "pack_format": "LOCKED_SIZE or empty string",
    "trade_unit_ean": "LOCKED_TRADE_EAN or empty string"
  }},
  "status": "found" or "no_data",
  "ean_valid": true or false,
  "phase_4_available": true or false,
  "prices": [
    {{
      "vendor_name": "Retailer Name (add ' (Out of stock)' if applicable, or ' (via <aggregator domain>)' per Rule C if source_url is a comparison site)",
      "market": "for Phases 1-3 use {market_upper}, for Phase 4 use actual country found e.g. DE, FR, NL",
      "currency": "for Phases 1-3 use {currency}, for Phase 4 use actual local currency e.g. EUR, GBP, PLN",
      "rsv_incl_vat": "numeric price as string e.g. 2.00, or empty string if promo-only",
      "vat_info": "incl. VAT (rate shown: X%)" or "incl. VAT (rate not stated)",
      "promo_price": "promo price as string, or empty string",
      "price_type_flag": "Regular" or "Promo-only" or "Non-comparable" or "[Name Match Only]" or "[Clearance]" or "[D2C]" or "[Niche]" or "[Niche] [Name Match Only]" or "[Cross-border]" or "[Cross-border] [Name Match Only]",
      "pack_format": "e.g. 150g",
      "per_unit_rsv": "",
      "source_url": "full URL where price is visible"
    }}
  ]
}}

Include EVERY valid source found across ALL phases. Aim for multiple rows per EAN.
If no prices found after exhausting all phases, return status "no_data" with empty prices array.
Review EVERY entry in every phase above before concluding no data — do not stop at the first one checked."""


def parse_gemini_json(text: str) -> dict:
    cleaned = text.strip()
    if "```json" in cleaned:
        cleaned = cleaned.split("```json", 1)[1]
        if "```" in cleaned: cleaned = cleaned.split("```", 1)[0]
    elif "```" in cleaned:
        cleaned = cleaned.split("```", 1)[1]
        if "```" in cleaned: cleaned = cleaned.split("```", 1)[0]
    cleaned = cleaned.strip()
    start = cleaned.find("{")
    if start < 0:
        raise ValueError(f"No JSON object found. Text: {cleaned[:200]}")
    depth = 0
    for i in range(start, len(cleaned)):
        if cleaned[i] == "{": depth += 1
        elif cleaned[i] == "}":
            depth -= 1
            if depth == 0:
                return json.loads(cleaned[start:i + 1])
    end = cleaned.rfind("}") + 1
    if end > start:
        return json.loads(cleaned[start:end])
    raise ValueError(f"Could not extract valid JSON. Text: {cleaned[:300]}")


# ---------------------------------------------------------------------------
# Deterministic outlier guard — catches stale/garbled snippet prices that a
# prompt-only instruction can silently fail to apply in a long context.
# ---------------------------------------------------------------------------
PRICE_NUMBER_RE = re.compile(r'(?<!\d)(\d{1,4}[.,]\d{2})(?!\d)')


def _extract_price_numbers(text: str) -> list:
    out = []
    for m in PRICE_NUMBER_RE.findall(text or ""):
        try:
            out.append(float(m.replace(",", ".")))
        except ValueError:
            pass
    return out


def _drop_price_outliers(prices: list, serp_phase_urls: dict, ean: str, multiplier: float = 2.5) -> list:
    """Discard rows whose rsv_incl_vat is a wild outlier vs. other price-like
    numbers already present in that row's own source snippet — the same
    signal the prompt asks Gemini to apply, checked here deterministically
    so it can't be skipped."""
    snippet_by_url = {r["url"]: r.get("snippet", "") for phase in serp_phase_urls.values() for r in phase}
    kept = []
    for p in prices:
        rsv = p.get("rsv_incl_vat", "")
        url = p.get("source_url", "")
        if not rsv or not url or url not in snippet_by_url:
            kept.append(p)
            continue
        try:
            reported = float(str(rsv).replace(",", "."))
        except (ValueError, TypeError):
            kept.append(p)
            continue
        others = [n for n in _extract_price_numbers(snippet_by_url[url]) if abs(n - reported) > 0.005]
        if others and reported > multiplier * max(others):
            logger.warning(f"[{ean}] Dropped outlier price {reported} for {p.get('vendor_name')} — "
                            f"{multiplier}x above other figures {others} in source snippet")
            continue
        kept.append(p)
    return kept


async def call_gemini_rest(ean: str, market: str, prompt: str) -> dict:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.0, "thinkingConfig": {"thinkingLevel": "LOW"}}}
    params = {"key": GEMINI_API_KEY}
    async with httpx.AsyncClient() as client:
        logger.info(f"[{ean}] REST API call to {GEMINI_MODEL}...")
        res = await client.post(url, json=payload, params=params, timeout=120.0)
        if res.status_code != 200:
            raise Exception(f"Gemini API {res.status_code}: {res.text[:500]}")
        data = res.json()
        candidates = data.get("candidates", [])
        if not candidates:
            raise Exception("No candidates in Gemini response")
        candidate = candidates[0]
        parts = candidate.get("content", {}).get("parts", [])
        response_text = "\n".join(p["text"] for p in parts if "text" in p)
        if not response_text:
            raise Exception(f"Empty response (finish={candidate.get('finishReason', 'unknown')})")
        logger.info(f"[{ean}] Got {len(response_text)} chars from REST API")
        return {"text": response_text}


async def call_gemini_sdk(ean: str, market: str, prompt: str) -> dict:
    client = genai.Client(api_key=GEMINI_API_KEY)
    config = types.GenerateContentConfig(temperature=0.0, thinking_config=types.ThinkingConfig(thinking_level="LOW"))
    def _call():
        return client.models.generate_content(model=GEMINI_MODEL, contents=prompt, config=config)
    logger.info(f"[{ean}] SDK call to {GEMINI_MODEL}...")
    response = await asyncio.get_event_loop().run_in_executor(None, _call)
    response_text = ""
    try:
        if response.text: response_text = response.text
    except (AttributeError, ValueError):
        pass
    if not response_text:
        try:
            for candidate in (response.candidates or []):
                if hasattr(candidate, 'content') and candidate.content:
                    for part in (candidate.content.parts or []):
                        if hasattr(part, 'text') and part.text: response_text += part.text
        except Exception:
            pass
    if not response_text:
        finish = "no_candidates"
        try: finish = str(response.candidates[0].finish_reason)
        except Exception: pass
        raise Exception(f"Empty SDK response (finish={finish})")
    logger.info(f"[{ean}] Got {len(response_text)} chars from SDK")
    return {"text": response_text}


async def call_gemini_for_ean(ean: str, market: str, user_name: str = "") -> dict:
    empty_result = {
        "ean": ean, "status": "error",
        "prices": [], "master_data": {"brand": "", "product_name": "", "pack_format": "", "trade_unit_ean": ""}
    }
    if not GEMINI_API_KEY:
        empty_result["error"] = "GEMINI_API_KEY not configured"
        return empty_result

    ean_identity_sources = {}
    serp_phase_urls = {"phase1": [], "phase2": [], "phase3": [], "phase4": []}
    async with httpx.AsyncClient() as client:
        ean_search_identity, go_upc_identity = await asyncio.gather(
            lookup_ean_search(ean, client), lookup_go_upc(ean, client)
        )
        ean_identity_sources = {"EAN-Search.org": ean_search_identity, "Go-UPC": go_upc_identity}
        search_name = user_name or ean_search_identity.get("name", "") or go_upc_identity.get("name", "")
        serp_phase_urls = await serp_discover_urls(ean, market, search_name, client)

    prompt = build_scrape_prompt(ean, market, user_name, ean_identity_sources, serp_phase_urls)
    all_serp_urls = [r["url"] for phase in serp_phase_urls.values() for r in phase]

    methods = [("REST", lambda: call_gemini_rest(ean, market, prompt))]
    if HAS_SDK:
        methods.append(("SDK", lambda: call_gemini_sdk(ean, market, prompt)))

    last_error = None
    for method_name, method_fn in methods:
        try:
            raw = await method_fn()
            response_text = raw["text"]
            result = parse_gemini_json(response_text)
            result["ean"] = ean

            if result.get("prices"):
                result["prices"] = _drop_price_outliers(result["prices"], serp_phase_urls, ean)

            md = result.get("master_data", {})
            product_name = md.get("product_name", "") or search_name

            all_candidate_urls = all_serp_urls
            if result.get("prices"):
                for price_entry in result["prices"]:
                    if not price_entry.get("source_url"):
                        vendor = (price_entry.get("vendor_name", "") or "").lower().split()
                        vendor_word = vendor[0] if vendor else ""
                        for url in all_candidate_urls:
                            if vendor_word and vendor_word in url.lower():
                                price_entry["source_url"] = url
                                break

            if result.get("prices"):
                async with httpx.AsyncClient() as client:
                    recovery_tasks = []
                    rows_needing_recovery = []
                    for price_entry in result["prices"]:
                        if not price_entry.get("source_url"):
                            rows_needing_recovery.append(price_entry)
                            recovery_tasks.append(serp_recover_url(price_entry.get("vendor_name", ""), product_name, ean, market, client))
                    if recovery_tasks:
                        recovered = await asyncio.gather(*recovery_tasks)
                        for price_entry, recovered_url in zip(rows_needing_recovery, recovered):
                            if recovered_url:
                                price_entry["source_url"] = recovered_url

            if result.get("prices"):
                non_cb = [p for p in result["prices"] if "[Cross-border]" not in p.get("price_type_flag", "")]
                cb = [p for p in result["prices"] if "[Cross-border]" in p.get("price_type_flag", "")]
                result["prices"] = non_cb + cb

            price_count = len(result.get("prices", []))
            logger.info(f"[{ean}] ✅ {method_name}: status={result.get('status')}, prices={price_count}")
            return result

        except Exception as e:
            last_error = str(e)
            logger.warning(f"[{ean}] {method_name} failed: {last_error}")
            await asyncio.sleep(1)
            continue

    empty_result["error"] = f"All methods failed. Last: {last_error}"
    logger.error(f"[{ean}] ❌ All methods failed: {last_error}")
    return empty_result


def compute_averages(all_results: list, market: str) -> dict:
    local_set = LOCAL_MARKETS.get(market.upper(), {market.upper()})
    averages = {}

    def remove_outliers(values):
        if len(values) < 4: return values
        s = sorted(values)
        q1 = s[len(s) // 4]; q3 = s[3 * len(s) // 4]; iqr = q3 - q1
        return [v for v in s if q1 - 1.5 * iqr <= v <= q3 + 1.5 * iqr]

    for result in all_results:
        ean = result.get("ean", "")
        prices = result.get("prices", [])
        if not prices:
            averages[ean] = {"standard_avg": None, "total_avg": None, "count": 0}
            continue
        standard_prices = []
        all_valid_prices = []
        for p in prices:
            flag = p.get("price_type_flag", "")
            rsv = p.get("rsv_incl_vat", "")
            p_market = p.get("market", "").upper()
            if not rsv or flag in ("Promo-only", "Non-comparable"):
                continue
            try:
                val = float(str(rsv).replace(",", ".").replace("£", "").replace("€", "").replace("kr", "").replace("zł", "").replace("\xa0", "").strip())
            except (ValueError, AttributeError):
                continue
            is_cross_border = "[Cross-border]" in flag or (p_market and p_market not in local_set and p_market != market.upper())
            if is_cross_border: continue
            all_valid_prices.append(val)
            if flag not in ("[Clearance]", "[D2C]"):
                standard_prices.append(val)
        standard_prices = remove_outliers(standard_prices)
        all_valid_prices = remove_outliers(all_valid_prices)
        averages[ean] = {
            "standard_avg": round(sum(standard_prices) / len(standard_prices), 2) if standard_prices else None,
            "total_avg": round(sum(all_valid_prices) / len(all_valid_prices), 2) if all_valid_prices else None,
            "count": len(all_valid_prices),
        }
    return averages


# ---------------------------------------------------------------------------
# Job queue background processing
# ---------------------------------------------------------------------------
async def process_job(job_id: str, market: str, eans: list, product_names: dict):
    """Background task: process EANs one by one (5 concurrent), update JOBS incrementally."""
    job = JOBS[job_id]
    semaphore = asyncio.Semaphore(5)

    async def process_one(ean: str):
        async with semaphore:
            user_name = product_names.get(ean, "")
            result = await call_gemini_for_ean(ean, market, user_name)
            # Append result and recompute averages incrementally
            job["results"].append(result)
            job["completed"] += 1
            job["averages"] = compute_averages(job["results"], market)
            logger.info(f"[Job {job_id}] {job['completed']}/{job['total']} complete")

    tasks = [process_one(ean) for ean in eans]
    await asyncio.gather(*tasks)
    job["status"] = "done"
    logger.info(f"[Job {job_id}] All {job['total']} EANs complete")


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------
@app.post("/scrape")
async def run_scraper(request: ScrapeRequest):
    market = request.market.upper().strip()
    eans = [e.strip() for e in request.eans if e.strip()]

    if len(eans) > 150:
        raise HTTPException(status_code=400, detail="Max 150 EANs per request")
    if not eans:
        raise HTTPException(status_code=400, detail="No EANs provided")
    if market not in GOLDEN_SITES:
        raise HTTPException(status_code=400, detail=f"Unsupported market. Supported: {', '.join(sorted(GOLDEN_SITES.keys()))}")

    job_id = str(uuid.uuid4())
    JOBS[job_id] = {
        "job_id": job_id,
        "market": market,
        "currency": CURRENCIES.get(market, "unknown"),
        "total": len(eans),
        "completed": 0,
        "status": "running",
        "results": [],
        "averages": {},
    }

    # Start background processing — do not await
    asyncio.create_task(process_job(job_id, market, eans, request.product_names))

    return {"job_id": job_id, "total": len(eans)}


@app.get("/job/{job_id}")
async def get_job(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job_id": job_id,
        "market": job["market"],
        "currency": job["currency"],
        "total": job["total"],
        "completed": job["completed"],
        "status": job["status"],
        "results": job["results"],
        "averages": job["averages"],
    }


@app.get("/health")
async def health():
    if not GEMINI_API_KEY:
        return {"status": "error", "detail": "GEMINI_API_KEY not set"}
    try:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
        payload = {"contents": [{"parts": [{"text": "Reply with exactly: OK"}]}]}
        async with httpx.AsyncClient() as client:
            res = await client.post(url, json=payload, params={"key": GEMINI_API_KEY}, timeout=15.0)
            if res.status_code != 200:
                return {"status": "error", "model": GEMINI_MODEL, "http_code": res.status_code, "detail": res.text[:300]}
            data = res.json()
            text = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
            return {"status": "ok", "model": GEMINI_MODEL, "test_response": text[:50],
                    "ean_search": "configured" if EAN_SEARCH_TOKEN else "not configured",
                    "go_upc": "configured" if GO_UPC_API_KEY else "not configured",
                    "serp_api": "configured" if SERP_API_KEY else "not configured"}
    except Exception as e:
        return {"status": "error", "detail": str(e)}


@app.get("/debug/{ean}")
async def debug_ean(ean: str, market: str = "UK", name: str = "", domain: str = ""):
    if not GEMINI_API_KEY:
        return {"error": "No API key"}

    async with httpx.AsyncClient() as client:
        ean_search_identity, go_upc_identity = await asyncio.gather(
            lookup_ean_search(ean, client), lookup_go_upc(ean, client)
        )
        ean_identity_sources = {"EAN-Search.org": ean_search_identity, "Go-UPC": go_upc_identity}
        search_name = name or ean_search_identity.get("name", "") or go_upc_identity.get("name", "")
        serp_phase_urls = await serp_discover_urls(ean, market.upper(), search_name, client)

    debug_info = {
        "ean_search_match": ean_search_identity or None,
        "go_upc_match": go_upc_identity or None,
        "serp_phase_counts": {k: len(v) for k, v in serp_phase_urls.items()},
        "serp_configured": bool(SERP_API_KEY),
    }
    if domain:
        debug_info["domain_entries"] = [
            {"phase": phase, **entry}
            for phase, entries in serp_phase_urls.items()
            for entry in entries
            if domain.lower() in entry["url"].lower()
        ]

    prompt = build_scrape_prompt(ean, market.upper(), name, ean_identity_sources, serp_phase_urls)
    debug_info["prompt_length"] = len(prompt)

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.0, "thinkingConfig": {"thinkingLevel": "LOW"}}}
    try:
        async with httpx.AsyncClient() as client:
            res = await client.post(url, json=payload, params={"key": GEMINI_API_KEY}, timeout=120.0)
        debug_info["model"] = GEMINI_MODEL
        debug_info["http_status"] = res.status_code
        if res.status_code != 200:
            debug_info["error"] = res.text[:500]
            return debug_info
        data = res.json()
        candidates = data.get("candidates", [])
        debug_info["candidate_count"] = len(candidates)
        if candidates:
            c = candidates[0]
            debug_info["finish_reason"] = c.get("finishReason", "unknown")
            parts = c.get("content", {}).get("parts", [])
            full_text = "\n".join(p["text"] for p in parts if "text" in p)
            debug_info["text_length"] = len(full_text)
            debug_info["text_preview"] = full_text[:2000] if full_text else None
            try:
                parsed = parse_gemini_json(full_text)
                debug_info["parse_ok"] = True
                debug_info["parsed_status"] = parsed.get("status")
                debug_info["parsed_price_count"] = len(parsed.get("prices", []))
            except Exception as parse_err:
                debug_info["parse_ok"] = False
                debug_info["parse_error"] = str(parse_err)
        return debug_info
    except Exception as e:
        debug_info["error"] = f"{type(e).__name__}: {e}" if str(e) else f"{type(e).__name__} (no message — likely a timeout)"
        return debug_info
