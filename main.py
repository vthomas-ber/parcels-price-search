import os
import json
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

# Try importing google-genai SDK; fall back to REST API if unavailable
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


@app.get("/")
async def read_index():
    return FileResponse("static/index.html")


class ScrapeRequest(BaseModel):
    market: str
    eans: list[str]
    product_names: dict[str, str] = {}  # EAN -> user-supplied product name + weight, optional


# --- Golden Website Registry ---
# DE_AT is a combined market covering both Germany and Austria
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
    "ES": "EUR",
    "UK": "GBP", "DK": "DKK", "PL": "PLN",
}

# Countries considered local (non-cross-border) per market key
LOCAL_MARKETS = {
    "DE_AT": {"DE", "AT"},
    "FR":    {"FR"},
    "UK":    {"UK"},
    "NL":    {"NL"},
    "BE":    {"BE"},
    "IT":    {"IT"},
    "ES":    {"ES"},
    "PL":    {"PL"},
    "DK":    {"DK"},
}


# ---------------------------------------------------------------------------
# EAN-Search.org lookup
# ---------------------------------------------------------------------------
async def lookup_ean_search(ean: str, client: httpx.AsyncClient) -> dict:
    """Query EAN-Search.org API for product identity."""
    if not EAN_SEARCH_TOKEN:
        return {}
    try:
        url = (
            f"https://api.ean-search.org/api"
            f"?token={EAN_SEARCH_TOKEN}&op=barcode-lookup&ean={ean}&format=json"
        )
        res = await client.get(url, timeout=8.0)
        if res.status_code == 200:
            data = res.json()
            if data and isinstance(data, list) and len(data) > 0 and "error" not in data[0]:
                item = data[0]
                name = item.get("name", "")
                garbage = ["upc lookup", "ninguno", "lookup ", "barcode", "unknown product", "#####"]
                if name and len(name.strip()) > 3 and not any(g in name.lower() for g in garbage):
                    logger.info(f"[{ean}] EAN-Search found: {name}")
                    return {
                        "name": name,
                        "brand": item.get("brand", ""),
                        "category": item.get("categoryName", ""),
                        "image": item.get("image", ""),
                    }
    except Exception as e:
        logger.warning(f"[{ean}] EAN-Search failed: {e}")
    return {}


# ---------------------------------------------------------------------------
# SerpAPI — full phased URL discovery
# ---------------------------------------------------------------------------

BLOCKED_DOMAINS = ["amazon.", "ebay.", "google.", "bing.", "youtube.", "facebook.", "instagram."]

GL_MAP = {
    "UK": "uk", "FR": "fr", "DE_AT": "de", "NL": "nl",
    "BE": "be", "IT": "it", "ES": "es", "PL": "pl", "DK": "dk",
}


async def _serp_query(query: str, gl: str, client: httpx.AsyncClient, ean: str, num: int = 10) -> list:
    """Single SerpAPI query. Returns list of (url, snippet, title) tuples."""
    try:
        params = {"q": query, "gl": gl, "api_key": SERP_API_KEY, "num": num}
        res = await client.get("https://serpapi.com/search", params=params, timeout=15.0)
        if res.status_code == 200:
            data = res.json()
            results = []
            for r in data.get("organic_results", []):
                url = r.get("link", "")
                if url and not any(b in url for b in BLOCKED_DOMAINS):
                    results.append({
                        "url": url,
                        "title": r.get("title", ""),
                        "snippet": r.get("snippet", ""),
                    })
            return results
    except Exception as e:
        logger.warning(f"[{ean}] SerpAPI query failed '{query[:60]}': {e}")
    return []


async def serp_discover_urls(
    ean: str, market: str, product_name: str, client: httpx.AsyncClient
) -> dict:
    """
    Full phased SerpAPI URL discovery.
    Returns dict with keys: phase1, phase2, phase3, phase4
    Each value is a list of {url, title, snippet} dicts — deduplicated within phase,
    cross-phase duplicates removed (earlier phase wins).
    """
    if not SERP_API_KEY:
        return {"phase1": [], "phase2": [], "phase3": [], "phase4": []}

    market_upper = market.upper()
    golden = GOLDEN_SITES.get(market_upper, [])
    gl = GL_MAP.get(market_upper, "us")
    local_set = LOCAL_MARKETS.get(market_upper, {market_upper})

    seen_urls = set()

    def dedup(results: list) -> list:
        out = []
        for r in results:
            if r["url"] not in seen_urls:
                seen_urls.add(r["url"])
                out.append(r)
        return out

    # --- PHASE 1: per-golden-site EAN search (one query per site) ---
    phase1_tasks = []
    for site in golden:
        phase1_tasks.append(_serp_query(f'site:{site} "{ean}"', gl, client, ean))
    # Also one combined query
    if golden:
        combined = " OR ".join([f"site:{s}" for s in golden])
        phase1_tasks.append(_serp_query(f'({combined}) "{ean}"', gl, client, ean))

    phase1_raw = []
    for batch in await asyncio.gather(*phase1_tasks):
        phase1_raw.extend(batch)
    phase1 = dedup(phase1_raw)

    # --- PHASE 2: extended national retailers ---
    phase2_tasks = [
        _serp_query(f'"{ean}"', gl, client, ean, num=10),
    ]
    if product_name:
        phase2_tasks.append(_serp_query(f'"{product_name}" price', gl, client, ean, num=10))
    phase2_raw = []
    for batch in await asyncio.gather(*phase2_tasks):
        phase2_raw.extend(batch)
    phase2 = dedup(phase2_raw)

    # --- PHASE 3: niche / D2C / clearance ---
    phase3_tasks = []
    if product_name:
        phase3_tasks.append(_serp_query(f'"{product_name}" buy online', gl, client, ean, num=10))
        phase3_tasks.append(_serp_query(f'"{ean}" OR "{product_name}" specialist retailer', gl, client, ean, num=10))
    phase3_raw = []
    for batch in await asyncio.gather(*phase3_tasks):
        phase3_raw.extend(batch)
    phase3 = dedup(phase3_raw)

    # --- PHASE 4: global cross-border (no gl restriction) ---
    phase4_tasks = [
        _serp_query(f'"{ean}"', "us", client, ean, num=10),  # global
    ]
    if product_name:
        phase4_tasks.append(_serp_query(f'"{product_name}" price buy', "us", client, ean, num=10))
    phase4_raw = []
    for batch in await asyncio.gather(*phase4_tasks):
        phase4_raw.extend(batch)
    # For phase 4, exclude local market URLs already found
    phase4 = []
    for r in phase4_raw:
        if r["url"] not in seen_urls:
            # Only include if it looks like it's from a different market
            is_local = any(
                local_domain_fragment in r["url"]
                for local_domain_fragment in _local_domain_fragments(local_set)
            )
            if not is_local:
                seen_urls.add(r["url"])
                phase4.append(r)

    total = len(phase1) + len(phase2) + len(phase3) + len(phase4)
    logger.info(f"[{ean}] SerpAPI discovered {total} URLs: P1={len(phase1)} P2={len(phase2)} P3={len(phase3)} P4={len(phase4)}")

    return {"phase1": phase1, "phase2": phase2, "phase3": phase3, "phase4": phase4}


def _local_domain_fragments(local_set: set) -> list:
    """Return domain fragments that suggest a URL is from a local market."""
    fragments = []
    tld_map = {"UK": [".co.uk", ".uk"], "DE": [".de"], "AT": [".at"], "FR": [".fr"],
               "NL": [".nl"], "BE": [".be"], "IT": [".it"], "ES": [".es"],
               "PL": [".pl"], "DK": [".dk"]}
    for market in local_set:
        fragments.extend(tld_map.get(market.upper(), []))
    return fragments


async def serp_recover_url(
    vendor_name: str, product_name: str, ean: str,
    market: str, client: httpx.AsyncClient
) -> str:
    """
    Post-processing: try to recover a live URL for a price row that has no valid URL.
    Returns a URL string or empty string.
    """
    if not SERP_API_KEY or not vendor_name:
        return ""

    gl = GL_MAP.get(market.upper(), "us")

    # Try vendor + EAN first, then vendor + product name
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
            logger.info(f"[{ean}] Recovered URL for {vendor_name}: {results[0]['url']}")
            return results[0]["url"]

    return ""


def _vendor_to_domain(vendor_name: str) -> str:
    """Best-effort guess at a vendor's domain from their display name."""
    # Strip common suffixes like "(Out of stock)"
    name = vendor_name.lower().split("(")[0].strip()
    # Remove spaces and common words
    name = name.replace(" ", "").replace("'", "").replace("&", "and")
    # Return as-is — SerpAPI will fuzzy-match well enough
    return name


# ---------------------------------------------------------------------------
# Prompt builder
# ---------------------------------------------------------------------------
def build_scrape_prompt(
    ean: str, market: str, user_name: str = "",
    ean_identity: dict = None, serp_phase_urls: dict = None
) -> str:
    market_upper = market.upper()
    golden = GOLDEN_SITES.get(market_upper, [])
    golden_str = ", ".join(golden)
    currency = CURRENCIES.get(market_upper, "unknown")
    site_queries = " OR ".join([f"site:{s}" for s in golden])
    local_set = LOCAL_MARKETS.get(market_upper, {market_upper})
    market_label = "DE and AT (Germany and Austria combined)" if market_upper == "DE_AT" else market_upper

    identity_block = ""
    if ean_identity:
        identity_block = f"""
CONFIRMED IDENTITY FROM EAN DATABASE:
  EAN-Search.org has confirmed this EAN corresponds to:
  Name:  {ean_identity.get('name', '')}
  Brand: {ean_identity.get('brand', '')}
  Use this as your starting point for LOCKED_BRAND and LOCKED_SIZE.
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
            return "\n".join(f"  - {r['url']}  [{r['title'][:60]}]" for r in phase_list[:15]) if phase_list else "  (none found)"

        serp_block = f"""
LIVE RETAILER URLS FROM REAL-TIME SEARCH — use these as your primary source for price extraction.
These are fresh URLs from Google's current index. Visit each one to extract prices.
DO NOT fabricate prices — only record prices you find on these pages.

Phase 1 — Golden retailer pages:
{fmt_urls(serp_phase_urls.get('phase1', []))}

Phase 2 — Extended national retailer pages:
{fmt_urls(serp_phase_urls.get('phase2', []))}

Phase 3 — Niche / D2C / specialist pages:
{fmt_urls(serp_phase_urls.get('phase3', []))}

Phase 4 — Cross-border / global pages (record original currency and country):
{fmt_urls(serp_phase_urls.get('phase4', []))}

For each URL above: visit it, confirm the product matches LOCKED identity, extract the price if present.
"""

    return f"""You are a precision price-scraping agent. Your task is to find current retail prices for EAN barcode {ean} in market {market_label} (currency: {currency}).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 0 — MANDATORY IDENTITY LOCK (do this FIRST, before any price search)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Before searching for prices, you MUST establish what product this EAN belongs to.
{identity_block}{user_name_block}
Also search for "{ean}" on ALL of these sources to confirm or supplement:
- openfoodfacts.org
- barcodelookup.com
- ean-search.org
- buycott.com
- upcitemdb.com

From these searches, extract and lock in:
  LOCKED_BRAND     = exact brand name (from databases or user input)
  LOCKED_NAME      = user-supplied name if provided above, otherwise exact product name from databases
  LOCKED_SIZE      = exact pack size / weight / volume (from databases or user input)
  LOCKED_TRADE_EAN = trade unit / case EAN (GTIN-14 or outer barcode) if found, otherwise empty string

CRITICAL: If two or more sources agree on the same product identity, that identity is confirmed.
If sources conflict or return no results but a user-supplied name was provided, use the user-supplied name and proceed.
If no user name was provided and sources conflict or return no results, set ean_valid = false and return status "no_data" immediately.

A WRONG PRODUCT IS A CRITICAL FAILURE. Returning no_data is always preferable to returning prices for the wrong product.
You must confirm: "EAN {ean} = [LOCKED_BRAND] [LOCKED_NAME] [LOCKED_SIZE]" before continuing.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 1 — PRICE SEARCH (only after identity is locked)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Now search for prices using ONLY the confirmed LOCKED_BRAND + LOCKED_NAME + LOCKED_SIZE.
{serp_block}
PHASE 1 — GOLDEN WEBSITES:
Search for the EAN "{ean}" on: {golden_str}
Also try: {site_queries}
Record ALL valid results. Then CONTINUE to Phase 2.

PHASE 2 — EXTENDED RETAILERS:
Search "{ean}" on any national grocery chain, health food store, pet store, or specialist retailer in {market_label}.
EXCLUDE: Amazon marketplace, eBay random sellers, Bol.com third-party.
Record ALL valid results. Then CONTINUE to Phase 3.

PHASE 3 — NICHE / CLEARANCE / D2C:
Search for the EAN and/or LOCKED product name on specialist retailers, brand D2C sites, clearance grocers in {market_label}.
Flag appropriately as [Niche], [Clearance], or [D2C].

PHASE 4 — GLOBAL CROSS-BORDER SEARCH (always run this phase after Phases 1-3):
Search globally for LOCKED_BRAND + LOCKED_NAME + LOCKED_SIZE with no market restriction.
Include international retailers across all countries: Carrefour, Albert Heijn, Walmart, Costco, Metro Cash & Carry, Faire, Ankorstore, and the brand's own D2C site globally.
EXCLUDE from Phase 4: any retailer already found in Phases 1-3, and any retailer in these local markets: {', '.join(local_set)}.
For each Phase 4 result:
  - Record the original local price as found — do NOT convert currencies
  - Record the actual local currency in the currency field (e.g. "EUR", "GBP", "PLN", "DKK")
  - Record the actual country where the price was found in the market field (e.g. "DE", "FR", "NL", "UK")
  - Flag all Phase 4 results as [Cross-border]
  - Apply all standard matching rules and BLOCKED SOURCES rule
Do NOT duplicate results already found in Phases 1-3.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
MATCHING RULES — apply to EVERY result before including it
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Rule A — Explicit EAN: The exact EAN {ean} AND the price must both be visible in the same search snippet or on the same product page.
Rule B — Double Match: If EAN not visible, ALL THREE must match exactly: Brand = LOCKED_BRAND, Pack size = LOCKED_SIZE, Product name = LOCKED_NAME.

DISCARD any result that fails both Rule A and Rule B.
DISCARD any result where product name or brand does not match LOCKED_BRAND / LOCKED_NAME.
Results matched by name only (not EAN) must be flagged [Name Match Only].
source_url MUST be a direct product page URL. If only a search results URL is available, leave source_url empty.
The product name, price, and source_url must all come from the same page.
BLOCKED SOURCES: Do NOT include results from Amazon (any domain) or eBay (any domain). Discard entirely.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PRICE RULES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
- Regular/base consumer price including VAT only.
- FORBIDDEN: 2-for-X, 3-for-X, loyalty-only, basket discounts, guessed prices.
- If ONLY a promo price exists: leave rsv_incl_vat empty, set price_type_flag to "Promo-only".
- "Was" prices count as regular price.
- Per-unit price ONLY if pack count is explicitly stated on the same page. Otherwise "Non-comparable".
- Out of stock but price visible: include with vendor_name like "Retailer (Out of stock)".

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
      "vendor_name": "Retailer Name (or 'Retailer Name (Out of stock)' if applicable)",
      "market": "for Phases 1-3 use {market_upper}, for Phase 4 use actual country found e.g. DE, FR, NL",
      "currency": "for Phases 1-3 use {currency}, for Phase 4 use actual local currency e.g. EUR, GBP, PLN",
      "rsv_incl_vat": "numeric price as string e.g. 2.00, or empty string if promo-only",
      "vat_info": "incl. VAT (rate shown: X%)" or "incl. VAT (rate not stated)",
      "promo_price": "promo price as string, or empty string",
      "price_type_flag": "Regular" or "Promo-only" or "Non-comparable" or "[Name Match Only]" or "[Clearance]" or "[D2C]" or "[Niche]" or "[Niche] [Name Match Only]" or "[Cross-border]" or "[Cross-border] [Name Match Only]",
      "pack_format": "e.g. 150g",
      "per_unit_rsv": "per-unit price as string, or Non-comparable",
      "source_url": "full URL where price is visible"
    }}
  ]
}}

Include EVERY valid source found across ALL phases. Aim for multiple rows per EAN.
If no prices found after exhausting all phases, return status "no_data" with empty prices array.
Search THOROUGHLY — execute at least 8-10 different search queries before concluding no data."""


def parse_gemini_json(text: str) -> dict:
    cleaned = text.strip()
    if "```json" in cleaned:
        cleaned = cleaned.split("```json", 1)[1]
        if "```" in cleaned:
            cleaned = cleaned.split("```", 1)[0]
    elif "```" in cleaned:
        cleaned = cleaned.split("```", 1)[1]
        if "```" in cleaned:
            cleaned = cleaned.split("```", 1)[0]
    cleaned = cleaned.strip()
    start = cleaned.find("{")
    if start < 0:
        raise ValueError(f"No JSON object found. Text starts with: {cleaned[:200]}")
    depth = 0
    for i in range(start, len(cleaned)):
        if cleaned[i] == "{":
            depth += 1
        elif cleaned[i] == "}":
            depth -= 1
            if depth == 0:
                return json.loads(cleaned[start:i + 1])
    end = cleaned.rfind("}") + 1
    if end > start:
        return json.loads(cleaned[start:end])
    raise ValueError(f"Could not extract valid JSON. Text: {cleaned[:300]}")


async def call_gemini_rest(ean: str, market: str, prompt: str) -> dict:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "tools": [{"google_search": {}}],
        "generationConfig": {"temperature": 0.1}
    }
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
            finish_reason = candidate.get("finishReason", "unknown")
            raise Exception(f"Empty response (finish={finish_reason})")
        logger.info(f"[{ean}] Got {len(response_text)} chars from REST API")
        grounding_urls = []
        for chunk in candidate.get("groundingMetadata", {}).get("groundingChunks", []):
            uri = chunk.get("web", {}).get("uri")
            if uri:
                grounding_urls.append(uri)
        queries = candidate.get("groundingMetadata", {}).get("webSearchQueries", [])
        if queries:
            logger.info(f"[{ean}] Gemini searched: {queries}")
        return {"text": response_text, "grounding_urls": grounding_urls}


async def call_gemini_sdk(ean: str, market: str, prompt: str) -> dict:
    client = genai.Client(api_key=GEMINI_API_KEY)
    config = types.GenerateContentConfig(
        tools=[types.Tool(google_search=types.GoogleSearch())],
        temperature=0.1,
    )
    def _call():
        return client.models.generate_content(model=GEMINI_MODEL, contents=prompt, config=config)
    logger.info(f"[{ean}] SDK call to {GEMINI_MODEL}...")
    response = await asyncio.get_event_loop().run_in_executor(None, _call)
    response_text = ""
    try:
        if response.text:
            response_text = response.text
    except (AttributeError, ValueError):
        pass
    if not response_text:
        try:
            for candidate in (response.candidates or []):
                if hasattr(candidate, 'content') and candidate.content:
                    for part in (candidate.content.parts or []):
                        if hasattr(part, 'text') and part.text:
                            response_text += part.text
        except Exception:
            pass
    if not response_text:
        finish = "no_candidates"
        try:
            finish = str(response.candidates[0].finish_reason)
        except Exception:
            pass
        raise Exception(f"Empty SDK response (finish={finish})")
    logger.info(f"[{ean}] Got {len(response_text)} chars from SDK")
    grounding_urls = []
    try:
        gm = response.candidates[0].grounding_metadata
        if gm and hasattr(gm, 'grounding_chunks'):
            for chunk in (gm.grounding_chunks or []):
                if hasattr(chunk, 'web') and chunk.web and hasattr(chunk.web, 'uri'):
                    grounding_urls.append(chunk.web.uri)
    except Exception:
        pass
    return {"text": response_text, "grounding_urls": grounding_urls}




async def call_gemini_for_ean(ean: str, market: str, user_name: str = "") -> dict:
    empty_result = {
        "ean": ean, "status": "error",
        "prices": [], "master_data": {"brand": "", "product_name": "", "pack_format": "", "trade_unit_ean": ""}
    }
    if not GEMINI_API_KEY:
        empty_result["error"] = "GEMINI_API_KEY not configured"
        return empty_result

    # Step 0a: EAN-Search identity lookup
    # Step 0b: SerpAPI phased URL discovery — all queries run in parallel
    ean_identity = {}
    serp_phase_urls = {"phase1": [], "phase2": [], "phase3": [], "phase4": []}

    async with httpx.AsyncClient() as client:
        search_name = user_name
        # Run EAN-Search first to get product name for better SerpAPI queries
        ean_identity = await lookup_ean_search(ean, client)
        if not search_name:
            search_name = ean_identity.get("name", "")

        # Full phased SerpAPI discovery
        serp_phase_urls = await serp_discover_urls(ean, market, search_name, client)

    prompt = build_scrape_prompt(ean, market, user_name, ean_identity, serp_phase_urls)

    # Flatten all SerpAPI URLs for enrichment fallback
    all_serp_urls = [
        r["url"] for phase in serp_phase_urls.values() for r in phase
    ]

    methods = [("REST", lambda: call_gemini_rest(ean, market, prompt))]
    if HAS_SDK:
        methods.append(("SDK", lambda: call_gemini_sdk(ean, market, prompt)))

    last_error = None
    for method_name, method_fn in methods:
        try:
            raw = await method_fn()
            response_text = raw["text"]
            grounding_urls = raw.get("grounding_urls", [])

            result = parse_gemini_json(response_text)
            result["ean"] = ean

            md = result.get("master_data", {})
            product_name = md.get("product_name", "") or search_name

            # Step 1: Enrich missing source URLs from SerpAPI + grounding
            all_candidate_urls = all_serp_urls + grounding_urls
            if result.get("prices"):
                for price_entry in result["prices"]:
                    if not price_entry.get("source_url"):
                        vendor = (price_entry.get("vendor_name", "") or "").lower().split()
                        vendor_word = vendor[0] if vendor else ""
                        for url in all_candidate_urls:
                            if vendor_word and vendor_word in url.lower():
                                price_entry["source_url"] = url
                                break

            # Step 2: For rows still missing a URL, run targeted SerpAPI recovery
            if result.get("prices"):
                async with httpx.AsyncClient() as client:
                    recovery_tasks = []
                    rows_needing_recovery = []
                    for price_entry in result["prices"]:
                        if not price_entry.get("source_url"):
                            rows_needing_recovery.append(price_entry)
                            recovery_tasks.append(
                                serp_recover_url(
                                    price_entry.get("vendor_name", ""),
                                    product_name, ean, market, client
                                )
                            )
                    if recovery_tasks:
                        recovered = await asyncio.gather(*recovery_tasks)
                        for price_entry, recovered_url in zip(rows_needing_recovery, recovered):
                            if recovered_url:
                                price_entry["source_url"] = recovered_url
                                logger.info(f"[{ean}] URL recovered for {price_entry.get('vendor_name')}")

            # Step 3: Sort cross-border to end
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
    """Compute average RSV. DE_AT treats both DE and AT as local. Cross-border always excluded."""
    local_set = LOCAL_MARKETS.get(market.upper(), {market.upper()})
    averages = {}

    def remove_outliers(values):
        if len(values) < 4:
            return values
        s = sorted(values)
        q1 = s[len(s) // 4]
        q3 = s[3 * len(s) // 4]
        iqr = q3 - q1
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
                val = float(
                    str(rsv).replace(",", ".").replace("£", "").replace("€", "")
                    .replace("kr", "").replace("zł", "").strip()
                )
            except (ValueError, AttributeError):
                continue

            is_cross_border = "[Cross-border]" in flag or (
                p_market and p_market not in local_set and p_market != market.upper()
            )
            if is_cross_border:
                continue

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


@app.post("/scrape")
async def run_scraper(request: ScrapeRequest):
    market = request.market.upper().strip()
    eans = [e.strip() for e in request.eans if e.strip()]

    if len(eans) > 20:
        raise HTTPException(status_code=400, detail="Max 20 EANs per request")
    if not eans:
        raise HTTPException(status_code=400, detail="No EANs provided")
    if market not in GOLDEN_SITES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported market. Supported: {', '.join(sorted(GOLDEN_SITES.keys()))}"
        )

    semaphore = asyncio.Semaphore(5)

    async def limited_call(ean):
        async with semaphore:
            user_name = request.product_names.get(ean, "")
            return await call_gemini_for_ean(ean, market, user_name)

    tasks = [limited_call(ean) for ean in eans]
    results = await asyncio.gather(*tasks)
    averages = compute_averages(list(results), market)

    return {
        "market": market,
        "currency": CURRENCIES.get(market, "unknown"),
        "results": results,
        "averages": averages,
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
            return {
                "status": "ok", "model": GEMINI_MODEL, "test_response": text[:50],
                "ean_search": "configured" if EAN_SEARCH_TOKEN else "not configured",
                "serp_api": "configured" if SERP_API_KEY else "not configured",
            }
    except Exception as e:
        return {"status": "error", "detail": str(e)}


@app.get("/debug/{ean}")
async def debug_ean(ean: str, market: str = "UK"):
    if not GEMINI_API_KEY:
        return {"error": "No API key"}
    prompt = build_scrape_prompt(ean, market.upper())
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "tools": [{"google_search": {}}],
        "generationConfig": {"temperature": 0.1},
    }
    try:
        async with httpx.AsyncClient() as client:
            res = await client.post(url, json=payload, params={"key": GEMINI_API_KEY}, timeout=120.0)
        debug_info = {"model": GEMINI_MODEL, "http_status": res.status_code}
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
            debug_info["text_preview"] = full_text[:800] if full_text else None
            gm = c.get("groundingMetadata", {})
            debug_info["search_queries"] = gm.get("webSearchQueries", [])
            debug_info["grounding_chunks"] = len(gm.get("groundingChunks", []))
        return debug_info
    except Exception as e:
        return {"error": str(e)}
