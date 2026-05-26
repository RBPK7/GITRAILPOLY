import asyncio
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional

import aiohttp
import pandas as pd
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
import logging

from polymarket import AsyncPublicClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

@dataclass
class Config:
    target_exit: Decimal = Decimal("0.60")
    poll_sec: float = 0.20
    csv_file: str = "claude_tracker_log.csv"
    slug_prefix: str = "btc-updown-5m-"
    window_seconds: int = 300
    clob_base_url: str = "https://clob.polymarket.com"
    max_retries: int = 3

CFG = Config()

def D(x):
    return Decimal(str(x))

def floor_to_5min_epoch(epoch_seconds):
    return epoch_seconds - (epoch_seconds % CFG.window_seconds)

def slug_from_ts(ts):
    return f"{CFG.slug_prefix}{ts}"

def extract_ts_from_slug(slug):
    m = re.match(r"btc-updown-5m-(\d+)$", slug)
    if not m:
        raise ValueError(f"Invalid slug format: {slug!r}")
    return int(m.group(1))

def get_current_start_slug():
    now_ts = int(time.time())
    current_start = floor_to_5min_epoch(now_ts)
    return slug_from_ts(current_start), current_start

def append_csv_row(row):
    df = pd.DataFrame([row])
    df.to_csv(
        CFG.csv_file,
        mode="a",
        header=not pd.io.common.file_exists(CFG.csv_file),
        index=False,
    )

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=5),
    retry=retry_if_exception_type((aiohttp.ClientError, asyncio.TimeoutError)),
    reraise=True,
)
async def fetch_last_trade(session, token_id):
    url = f"{CFG.clob_base_url}/last-trade-price"
    async with session.get(url, params={"token_id": token_id}, timeout=aiohttp.ClientTimeout(total=5)) as r:
        r.raise_for_status()
        data = await r.json()
        if data.get("price") is None:
            return None
        return D(data["price"])

async def monitor_one_window(client, session, market_slug):
    market = await client.get_market(slug=market_slug)
    yes_id = market.outcomes.yes.token_id
    no_id = market.outcomes.no.token_id

    if yes_id is None or no_id is None:
        raise RuntimeError("Could not get YES/NO token IDs.")

    end_dt = market.state.end_date
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=timezone.utc)

    start_ts = extract_ts_from_slug(market_slug)
    start_dt = datetime.fromtimestamp(start_ts, tz=timezone.utc)

    logger.info("=" * 42)
    logger.info(f"Market   : {market.question}")
    logger.info(f"Slug     : {market_slug}")
    logger.info(f"Start UTC: {start_dt.isoformat()}")
    logger.info(f"End UTC  : {end_dt.isoformat()}")
    logger.info(f"Target   : {CFG.target_exit}")
    logger.info("=" * 42)

    yes_hit = False
    no_hit = False
    yes_hit_time = None
    no_hit_time = None
    start_mono = time.monotonic()

    while True:
        left = end_dt.timestamp() - time.time()
        if left <= 0:
            break

        try:
            yes_price, no_price = await asyncio.gather(
                fetch_last_trade(session, yes_id),
                fetch_last_trade(session, no_id),
            )

            logger.info(f"{left:5.1f}s left | YES={yes_price} | NO={no_price}")
            elapsed = time.monotonic() - start_mono

            if yes_price is not None and not yes_hit and yes_price >= CFG.target_exit:
                yes_hit = True
                yes_hit_time = elapsed
                logger.info(f"YES hit {CFG.target_exit} at {elapsed:.2f}s")

            if no_price is not None and not no_hit and no_price >= CFG.target_exit:
                no_hit = True
                no_hit_time = elapsed
                logger.info(f"NO hit {CFG.target_exit} at {elapsed:.2f}s")

            if yes_hit and no_hit:
                logger.info("Both sides hit. Waiting for session to close...")
                await asyncio.sleep(max(0, left))
                break

        except Exception as e:
            logger.warning(f"Price fetch error: {e}")

        await asyncio.sleep(CFG.poll_sec)

    both_hit = yes_hit and no_hit

    logger.info("----- WINDOW SUMMARY -----")
    logger.info(f"YES hit : {yes_hit} | time: {yes_hit_time}")
    logger.info(f"NO hit  : {no_hit} | time: {no_hit_time}")
    logger.info(f"BOTH hit: {both_hit}")
    logger.info("--------------------------")

    append_csv_row({
        "market_slug": market_slug,
        "market_question": market.question,
        "window_start_utc": start_dt.isoformat(),
        "window_end_utc": end_dt.isoformat(),
        "yes_hit": int(yes_hit),
        "no_hit": int(no_hit),
        "both_hit": int(both_hit),
        "yes_hit_time_sec": f"{yes_hit_time:.2f}" if yes_hit_time is not None else "",
        "no_hit_time_sec": f"{no_hit_time:.2f}" if no_hit_time is not None else "",
        "notes": "success=both YES and NO touched 0.60",
    })

    return {"market_slug": market_slug, "yes_hit": yes_hit, "no_hit": no_hit, "both_hit": both_hit}

async def main():
    current_slug, current_start_ts = get_current_start_slug()
    total = both_hit_count = yes_hit_count = no_hit_count = 0

    async with aiohttp.ClientSession() as session:
        async with AsyncPublicClient() as client:
            while True:
                try:
                    result = await monitor_one_window(client, session, current_slug)
                    total += 1
                    if result["yes_hit"]: yes_hit_count += 1
                    if result["no_hit"]: no_hit_count += 1
                    if result["both_hit"]: both_hit_count += 1

                    logger.info("── CUMULATIVE STATS ──────────────────────")
                    logger.info(f"Windows  : {total}")
                    logger.info(f"YES rate : {yes_hit_count / total * 100:.1f}%")
                    logger.info(f"NO rate  : {no_hit_count / total * 100:.1f}%")
                    logger.info(f"BOTH rate: {both_hit_count / total * 100:.1f}%")
                    logger.info("──────────────────────────────────────────")

                    current_start_ts += CFG.window_seconds
                    current_slug = slug_from_ts(current_start_ts)

                except Exception as e:
                    logger.error(f"Window error: {e}")
                    logger.info("Resyncing to current live market...")
                    current_slug, current_start_ts = get_current_start_slug()
                    await asyncio.sleep(1)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Stopped by user. Goodbye!")
