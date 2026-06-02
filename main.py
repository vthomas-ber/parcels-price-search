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
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3-flash-preview")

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
    product_names: dict[str, str] = {}  #EAN -> user-supplied product name, optional

# --- Golden Website Registry ---
GOLDEN_SITES = {
    "FR": ["carrefour.fr", "auchan.fr", "coursesu.com", "intermarche.com", "monoprix.fr", "franprix.fr"],
    "UK": ["tesco.com", "sainsburys.co.uk", "asda.com", "morrisons.com", "iceland.co.uk", "waitrose.com", "trolley.co.uk"],
    "NL": ["ah.nl", "jumbo.com", "plus.nl", "dirk.nl", "vomar.nl"],
    "BE": ["delhaize.be", "colruyt.be", "carrefour.be", "ah.be"],
    "DE": ["rewe.de", "edeka.de", "kaufland.de", "dm.de", "rossmann.de"],
    "DK": ["nemlig.com", "bilkatogo.dk", "rema1000.dk", "netto.dk"],
    "IT": ["carrefour.it", "conad.it", "esselunga.it", "coop.it"],
    "ES": ["carrefour.es", "mercadona.es", "dia.es", "alcampo.es"],
    "PL": ["carrefour.pl", "auchan.pl", "biedronka.pl"],
    "AT": ["billa.at", "spar.at", "hofer.at", "gurkerl.at"],
}

CURRENCIES = {
    "FR": "EUR", "NL": "EUR", "BE": "EUR", "DE": "EUR", "IT": "EUR",
    "ES": "EUR", "AT": "EUR",
    "UK": "GBP", "DK": "DKK", "PL": "PLN",
}


def build_scrape_prompt(ean: str, market: str, user_name: str = "") -> str:
    """Build the prompt encoding the full phased search logic from the gem spec."""
    market_upper = market.upper()
    golden = GOLDEN_SITES.get(market_upper, [])
    golden_str = ", ".join(golden)
    currency = CURRENCIES.get(market_upper, "unknown")
    site_queries = " OR ".join([f"site:{s}" for s in golden])

    user_name_block = ""
    if user_name:
        user_name_block = f"""
USER-SUPPLIED PRODUCT NAME: "{user_name}"
The user has provided this product name for EAN {ean}. Use it as LOCKED_NAME regardless of what databases return.
Use the databases only to confirm LOCKED_BRAND and LOCKED_SIZE. If the database name differs from the user-supplied name, the user-supplied name takes priority — this accounts for regional naming and language differences.
"""

    return f"""You are a precision price-scraping agent. Your task is to find current retail prices for EAN barcode {ean} in market {market_upper} (currency: {currency}).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 0 — MANDATORY IDENTITY LOCK (do this FIRST, before any price search)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Before searching for prices, you MUST establish what product this EAN belongs to.
{user_name_block}
Search for "{ean}" on ALL of these sources:
- openfoodfacts.org
- barcodelookup.com
- ean-search.org
- buycott.com
- upcitemdb.com

From these searches, extract and lock in:
  LOCKED_BRAND = exact brand name (from databases)
  LOCKED_NAME  = user-supplied name if provided above, otherwise exact product name from databases
  LOCKED_SIZE  = exact pack size / weight / volume (from databases)

CRITICAL: If two or more of these sources agree on the same product identity, that identity is confirmed.
If sources conflict or return no results but a user-supplied name was provided, use the user-supplied name and proceed.
If no user name was provided and sources conflict or return no results, set ean_valid = false and return status "no_data" immediately.

A WRONG PRODUCT IS A CRITICAL FAILURE. Returning no_data is always preferable to returning prices for the wrong product.
You must be able to answer: "I have confirmed from an EAN database that EAN {ean} = [LOCKED_BRAND] [LOCKED_NAME] [LOCKED_SIZE]" before continuing.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
STEP 1 — PRICE SEARCH (only after identity is locked)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Now search for prices using ONLY the confirmed LOCKED_BRAND + LOCKED_NAME + LOCKED_SIZE.

PHASE 1 — GOLDEN WEBSITES:
Search for the EAN "{ean}" on: {golden_str}
Also try: {site_queries}
Record ALL valid results. Then CONTINUE to Phase 2.

PHASE 2 — EXTENDED RETAILERS:
Search "{ean}" on any national grocery chain, health food store, pet store, or specialist retailer in {market_upper}.
EXCLUDE: Amazon marketplace, eBay random sellers, Bol.com third-party.
Record ALL valid results. Then CONTINUE to Phase 3.

PHASE 3 — NICHE / CLEARANCE / D2C:
Search for the EAN and/or LOCKED product name on specialist retailers, brand D2C sites, clearance grocers in {market_upper}.
Flag appropriately as [Niche], [Clearance], or [D2C].

PHASE 4 — GLOBAL CROSS-BORDER SEARCH (always run this phase after Phases 1-3):
Search globally for LOCKED_BRAND + LOCKED_NAME + LOCKED_SIZE with no market restriction.
Include international retailers across all countries: Carrefour, Albert Heijn, Walmart, Costco, Metro Cash & Carry, Faire, Ankorstore, and the brand's own D2C site globally.
For each result found:
  - Record the actual country where the price was found in the market field (e.g. "DE", "FR", "NL", "UK") — not {market_upper}
  - Record the original local price as found, do NOT convert to {currency}
  - Record the actual local currency in the currency field (e.g. "EUR", "GBP", "PLN", "DKK")
  - Record the actual country where the price was found in the market field (e.g. "DE", "FR", "NL", "UK")
  - Flag all Phase 4 results as [Cross-border]
  - Apply all standard matching rules (Rule A and Rule B still apply)
  - Apply the BLOCKED SOURCES rule (no Amazon or eBay)
Do NOT duplicate results already found in Phases 1-3 from the same retailer.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
MATCHING RULES — apply to EVERY result before including it
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Rule A — Explicit EAN: The exact EAN {ean} AND the price must both be visible in the same search snippet or on the same product page. If the EAN appears on a different page from where the price is shown, Rule A is NOT satisfied.
Rule B — Double Match: If EAN not visible, ALL THREE must match the LOCKED identity exactly:
  1. Brand = LOCKED_BRAND
  2. Pack size = LOCKED_SIZE
  3. Product name/variant = LOCKED_NAME

DISCARD any result that fails both Rule A and Rule B.
DISCARD any result where the product name or brand does not match LOCKED_BRAND / LOCKED_NAME — even if the price seems plausible.
Results matched by name only (not EAN) must be flagged [Name Match Only].
source_url MUST be a direct product page URL. Do NOT include search results pages, category pages, or homepages as source_url. If only a search results URL is available, leave source_url as an empty string.
The product name, price, and source_url must all come from the same page. Do not combine a product name from one search result with a URL or price from a different search result.
BLOCKED SOURCES: Do NOT include any results from Amazon (any domain: amazon.co.uk, amazon.de, amazon.fr, amazon.com, etc.) or eBay (any domain: ebay.co.uk, ebay.de, ebay.com, etc.). Discard these results entirely regardless of price or match quality.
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
    """Robustly extract JSON from Gemini response text."""
    cleaned = text.strip()

    # Strip markdown code blocks
    if "```json" in cleaned:
        cleaned = cleaned.split("```json", 1)[1]
        if "```" in cleaned:
            cleaned = cleaned.split("```", 1)[0]
    elif "```" in cleaned:
        cleaned = cleaned.split("```", 1)[1]
        if "```" in cleaned:
            cleaned = cleaned.split("```", 1)[0]

    cleaned = cleaned.strip()

    # Find outermost JSON object
    start = cleaned.find("{")
    if start < 0:
        raise ValueError(f"No JSON object found. Text starts with: {cleaned[:200]}")

    # Find matching closing brace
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
    """Call Gemini via REST API directly — more reliable than SDK for grounded search."""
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
            error_text = res.text[:500]
            logger.error(f"[{ean}] REST API error {res.status_code}: {error_text}")
            raise Exception(f"Gemini API {res.status_code}: {error_text}")

        data = res.json()

        # Extract text from response
        text_parts = []
        candidates = data.get("candidates", [])
        if not candidates:
            logger.warning(f"[{ean}] No candidates in response")
            raise Exception("No candidates in Gemini response")

        candidate = candidates[0]
        content = candidate.get("content", {})
        parts = content.get("parts", [])

        for part in parts:
            if "text" in part:
                text_parts.append(part["text"])

        response_text = "\n".join(text_parts)

        if not response_text:
            # Log what we got for debugging
            finish_reason = candidate.get("finishReason", "unknown")
            grounding = candidate.get("groundingMetadata", {})
            queries = grounding.get("webSearchQueries", [])
            logger.warning(f"[{ean}] Empty text. finish={finish_reason}, queries={queries}")
            raise Exception(f"Empty response (finish={finish_reason}, searched={len(queries)} queries)")

        logger.info(f"[{ean}] Got {len(response_text)} chars from REST API")

        # Extract grounding URLs
        grounding_urls = []
        grounding_meta = candidate.get("groundingMetadata", {})
        for chunk in grounding_meta.get("groundingChunks", []):
            web = chunk.get("web", {})
            if web.get("uri"):
                grounding_urls.append(web["uri"])

        search_queries = grounding_meta.get("webSearchQueries", [])
        if search_queries:
            logger.info(f"[{ean}] Gemini searched: {search_queries}")

        return {
            "text": response_text,
            "grounding_urls": grounding_urls
        }


async def call_gemini_sdk(ean: str, market: str, prompt: str) -> dict:
    """Call Gemini via the Python SDK."""
    client = genai.Client(api_key=GEMINI_API_KEY)

    config = types.GenerateContentConfig(
        tools=[types.Tool(google_search=types.GoogleSearch())],
        temperature=0.1,
    )

    def _call():
        return client.models.generate_content(
            model=GEMINI_MODEL, contents=prompt, config=config,
        )

    logger.info(f"[{ean}] SDK call to {GEMINI_MODEL}...")
    response = await asyncio.get_event_loop().run_in_executor(None, _call)

    # Try multiple methods to extract text
    response_text = ""

    # Method 1: .text accessor
    try:
        if response.text:
            response_text = response.text
    except (AttributeError, ValueError):
        pass

    # Method 2: dig into parts
    if not response_text:
        try:
            if response.candidates:
                for candidate in response.candidates:
                    if hasattr(candidate, 'content') and candidate.content:
                        if hasattr(candidate.content, 'parts') and candidate.content.parts:
                            for part in candidate.content.parts:
                                if hasattr(part, 'text') and part.text:
                                    response_text += part.text
        except Exception:
            pass

    if not response_text:
        finish = "unknown"
        try:
            finish = str(response.candidates[0].finish_reason) if response.candidates else "no_candidates"
        except Exception:
            pass
        raise Exception(f"Empty SDK response (finish={finish})")

    logger.info(f"[{ean}] Got {len(response_text)} chars from SDK")

    # Extract grounding URLs
    grounding_urls = []
    try:
        if response.candidates and response.candidates[0].grounding_metadata:
            gm = response.candidates[0].grounding_metadata
            if hasattr(gm, 'grounding_chunks') and gm.grounding_chunks:
                for chunk in gm.grounding_chunks:
                    if hasattr(chunk, 'web') and chunk.web and hasattr(chunk.web, 'uri'):
                        grounding_urls.append(chunk.web.uri)
            if hasattr(gm, 'web_search_queries') and gm.web_search_queries:
                logger.info(f"[{ean}] Gemini searched: {gm.web_search_queries}")
    except Exception:
        pass

    return {
        "text": response_text,
        "grounding_urls": grounding_urls
    }

async def validate_prices_urls(prices: list[dict]) -> list[dict]:
    """Remove price entries with confirmed dead URLs."""
    async with httpx.AsyncClient() as client:
        async def check(p):
            url = p.get("source_url", "")
            if not url:
                return p
            try:
                r = await client.head(url, timeout=5, follow_redirects=True)
                if r.status_code == 404:
                    return None
                return p
            except:
                return p
        results = await asyncio.gather(*[check(p) for p in prices])
        return [p for p in results if p is not None]

async def call_gemini_for_ean(ean: str, market: str, user_name: str = "") -> dict:
    """Call Gemini with retries, trying REST API first (more reliable for grounding)."""
    empty_result = {
        "ean": ean, "status": "error",
        "prices": [], "master_data": {"brand": "", "product_name": "", "pack_format": "", "trade_unit_ean": ""}
    }

    if not GEMINI_API_KEY:
        empty_result["error"] = "GEMINI_API_KEY not configured"
        return empty_result

    prompt = build_scrape_prompt(ean, market, user_name)
    
    # Try REST API first (most reliable), then SDK as fallback
    methods = [
        ("REST", lambda: call_gemini_rest(ean, market, prompt)),
    ]
    if HAS_SDK:
        methods.append(("SDK", lambda: call_gemini_sdk(ean, market, prompt)))

    last_error = None
    for method_name, method_fn in methods:
        try:
            raw = await method_fn()
            response_text = raw["text"]
            grounding_urls = raw.get("grounding_urls", [])

            # Parse JSON
            result = parse_gemini_json(response_text)
            result["ean"] = ean

            # Enrich missing source URLs from grounding metadata
            if grounding_urls and result.get("prices"):
                for price_entry in result["prices"]:
                    if not price_entry.get("source_url"):
                        vendor = price_entry.get("vendor_name", "").lower().split()[0] if price_entry.get("vendor_name") else ""
                        for url in grounding_urls:
                            if vendor and vendor in url.lower():
                                price_entry["source_url"] = url
                                break

            # Validate URLs — remove confirmed dead links
            if result.get("prices"):
                result["prices"] = await validate_prices_urls(result["prices"])

            # Sort cross-border results to end, preserving order within each group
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


def compute_averages(all_results: list[dict]) -> dict:
    """Compute average RSV per EAN following spec rules."""
    averages = {}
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
            if not rsv or flag in ("Promo-only", "Non-comparable"):
                continue

            try:
                val = float(str(rsv).replace(",", ".").replace("£", "").replace("€", "").replace("kr", "").strip())
            except (ValueError, AttributeError):
                continue

            if "[Cross-border]" in flag:
                continue
            all_valid_prices.append(val)
            if flag not in ("[Clearance]", "[D2C]"):
                standard_prices.append(val)
                
        def remove_outliers(values):
            if len(values) < 4:
                return values
            s = sorted(values)
            q1 = s[len(s) // 4]
            q3 = s[3 * len(s) // 4]
            iqr = q3 - q1
            return [v for v in s if q1 - 1.5 * iqr <= v <= q3 + 1.5 * iqr]

        standard_prices = remove_outliers(standard_prices)
        all_valid_prices = remove_outliers(all_valid_prices)

        std_avg = round(sum(standard_prices) / len(standard_prices), 2) if standard_prices else None
        total_avg = round(sum(all_valid_prices) / len(all_valid_prices), 2) if all_valid_prices else None

        averages[ean] = {
            "standard_avg": std_avg,
            "total_avg": total_avg,
            "count": len(all_valid_prices)
        }

    return averages


@app.post("/scrape")
async def run_scraper(request: ScrapeRequest):
    market = request.market.upper().strip()
    eans = [e.strip() for e in request.eans if e.strip()]

    if len(eans) > 10:
        raise HTTPException(status_code=400, detail="Max 10 EANs per request")
    if not eans:
        raise HTTPException(status_code=400, detail="No EANs provided")
    if market not in GOLDEN_SITES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported market. Supported: {', '.join(sorted(GOLDEN_SITES.keys()))}"
        )

    # Process EANs concurrently (max 3 at a time to respect rate limits)
    semaphore = asyncio.Semaphore(3)

    async def limited_call(ean):
        async with semaphore:
            user_name = request.product_names.get(ean, "")
            return await call_gemini_for_ean(ean, market, user_name)

    tasks = [limited_call(ean) for ean in eans]    
    results = await asyncio.gather(*tasks)

    averages = compute_averages(results)

    return {
        "market": market,
        "currency": CURRENCIES.get(market, "unknown"),
        "results": results,
        "averages": averages
    }


@app.get("/health")
async def health():
    """Health check — verifies Gemini API key works via REST."""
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
            return {"status": "ok", "model": GEMINI_MODEL, "test_response": text[:50]}
    except Exception as e:
        return {"status": "error", "detail": str(e)}


@app.get("/debug/{ean}")
async def debug_ean(ean: str, market: str = "UK"):
    """Debug endpoint — shows raw Gemini REST response for a single EAN."""
    if not GEMINI_API_KEY:
        return {"error": "No API key"}

    prompt = build_scrape_prompt(ean, market.upper())
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "tools": [{"google_search": {}}],
        "generationConfig": {"temperature": 0.1}
    }

    try:
        async with httpx.AsyncClient() as client:
            res = await client.post(url, json=payload, params={"key": GEMINI_API_KEY}, timeout=120.0)

        debug_info = {
            "model": GEMINI_MODEL,
            "http_status": res.status_code,
        }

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
            debug_info["parts_count"] = len(parts)

            text_parts = [p["text"] for p in parts if "text" in p]
            full_text = "\n".join(text_parts)
            debug_info["text_length"] = len(full_text)
            debug_info["text_preview"] = full_text[:800] if full_text else None

            gm = c.get("groundingMetadata", {})
            debug_info["search_queries"] = gm.get("webSearchQueries", [])
            debug_info["grounding_chunks"] = len(gm.get("groundingChunks", []))

        return debug_info

    except Exception as e:
        return {"error": str(e)}
