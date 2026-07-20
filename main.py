import os
import uuid
import asyncio
import logging
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel

import price_pipeline

# --- Logging ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("price-scraper")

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


# ---------------------------------------------------------------------------
# Job queue background processing — scraping itself lives in price_pipeline.py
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
    if market not in price_pipeline.TIER_1:
        raise HTTPException(status_code=400, detail=f"Unsupported market. Supported: {', '.join(sorted(price_pipeline.TIER_1.keys()))}")

    job_id = str(uuid.uuid4())
    JOBS[job_id] = {
        "job_id": job_id,
        "market": market,
        "currency": price_pipeline.CURRENCIES.get(market, "unknown"),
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
    if not price_pipeline.SERP_API_KEY:
        return {"status": "error", "detail": "SERP_API_KEY not set — the pipeline cannot discover any retailer pages without it"}

    gemini_status = "not configured"
    if price_pipeline.GEMINI_API_KEY:
        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{price_pipeline.GEMINI_MODEL}:generateContent"
            payload = {"contents": [{"parts": [{"text": "Reply with exactly: OK"}]}]}
            async with httpx.AsyncClient() as client:
                res = await client.post(url, json=payload, params={"key": price_pipeline.GEMINI_API_KEY}, timeout=15.0)
            gemini_status = "ok" if res.status_code == 200 else f"error (HTTP {res.status_code})"
        except Exception as e:
            gemini_status = f"error ({e})"

    return {
        "status": "ok",
        "serp_api": "configured",
        "go_upc_identity_seed": "configured" if price_pipeline.GO_UPC_API_KEY else "not configured (bare EANs with no user-supplied name will have no search seed)",
        "gemini_last_resort_reader": gemini_status,
        "gemini_model": price_pipeline.GEMINI_MODEL,
        "html_parser": price_pipeline.HTML_PARSER,
    }


@app.get("/debug/{ean}")
async def debug_ean(ean: str, market: str = "UK", name: str = "", domain: str = ""):
    """Runs the real discover step, and — if domain= is given — the real fetch+
    parse+verify step for matching candidates, so a specific retailer's actual
    outcome (dropped, and why, or the verified price + evidence) is visible."""
    market = market.upper()
    limits = httpx.Limits(max_connections=price_pipeline.FETCH_CONCURRENCY)
    async with httpx.AsyncClient(limits=limits) as client:
        candidates = await price_pipeline.discover(client, ean, market, name)
        debug_info = {
            "candidates_found": len(candidates),
            "candidates_by_tier": {
                tier: sum(1 for _, _, t in candidates if t == tier) for tier in ("T1", "T2", "T3")
            },
            "candidates": [{"url": u, "domain": d, "tier": t} for u, d, t in candidates],
        }
        if domain:
            matches = [(u, d, t) for u, d, t in candidates if domain.lower() in d.lower()]
            scraped = []
            for u, d, t in matches:
                row = await price_pipeline.scrape_one(client, ean, market, u, d, t)
                scraped.append(row or {"url": u, "domain": d, "tier": t,
                                        "result": "dropped — fetch failed, no price parsed, or evidence gate failed"})
            debug_info["domain_matches"] = len(matches)
            debug_info["domain_scrape_results"] = scraped
    return debug_info
