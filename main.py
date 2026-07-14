import os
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

# google-genai SDK removed: Gemini no longer performs grounded search.
# It is now only a last-resort reader of page text we have already fetched,
# called over plain REST from price_pipeline.py.

app = FastAPI()

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ---------------------------------------------------------------------------
# In-memory job store
# ---------------------------------------------------------------------------
import price_pipeline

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

LOCAL_MARKETS = {
    "DE_AT": {"DE", "AT"}, "FR": {"FR"}, "UK": {"UK"}, "NL": {"NL"},
    "BE": {"BE"}, "IT": {"IT"}, "ES": {"ES"}, "PL": {"PL"}, "DK": {"DK"},
}


# ---------------------------------------------------------------------------
# EAN-Search.org
# ---------------------------------------------------------------------------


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










# ---------------------------------------------------------------------------
# Prompt builder
# ---------------------------------------------------------------------------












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
            result = await price_pipeline.run_ean(ean, market, user_name)
            # Append result and recompute averages incrementally
            job["results"].append(result)
            job["completed"] += 1
            job["averages"] = price_pipeline.compute_averages(job["results"], market)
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
    """Tests the DISCOVERY engine, because that is what the pipeline now depends on.
    The old check only proved a Gemini key existed — which told us nothing about
    whether the prices coming out would be correct."""
    if not SERP_API_KEY:
        return {"status": "error", "detail": "SERP_API_KEY not set — pipeline cannot run"}

    out = {"engine": "deterministic (serpapi -> fetch -> parse -> verify)"}
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(
                "https://serpapi.com/search.json",
                params={"engine": "google", "q": "test", "api_key": SERP_API_KEY, "num": 1},
                timeout=15.0,
            )
        out["serpapi"] = "ok" if r.status_code == 200 else f"http {r.status_code}"
    except Exception as e:
        out["serpapi"] = f"error: {e}"

    # Gemini is now OPTIONAL: it is only the last-resort reader of text we fetched.
    out["gemini_reader"] = "configured" if GEMINI_API_KEY else "not set (optional)"
    out["status"] = "ok" if out.get("serpapi") == "ok" else "error"
    return out


@app.get("/debug/{ean}")
async def debug_ean(ean: str, market: str = "UK"):
    """Shows each verified row with the literal page text the price was read
    from. This is the audit trail the old tool never had."""
    market = market.upper()
    result = await price_pipeline.run_ean(ean, market)
    return {
        "ean": ean,
        "market": market,
        "scraped_at": result.get("scraped_at"),
        "verified_rows": len(result.get("prices", [])),
        "rows": [
            {
                "vendor": p["vendor_name"], "tier": p["tier"],
                "price": p["rsv_incl_vat"], "parse_method": p["parse_method"],
                "ean_on_page": p["ean_on_page"], "evidence": p["price_evidence"],
                "url": p["source_url"],
            }
            for p in result.get("prices", [])
        ],
    }
