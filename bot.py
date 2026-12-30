import argparse
import html
import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

# Ensure UTF-8 output on Windows consoles
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "state.json"
STATE_LOCK = threading.Lock()

COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"
COINGLASS_OI_EXCHANGE_LIST_URL = (
    "https://open-api-v4.coinglass.com/api/futures/openInterest/exchange-list"
)
BINANCE_SPOT_BASE = "https://data-api.binance.vision"
BINANCE_SPOT_FALLBACK = "https://api.binance.com"
BINANCE_FUTURES_BASE = "https://fapi.binance.com"
BINANCE_OI_HIST_URL = "https://fapi.binance.com/futures/data/openInterestHist"
OKX_OI_URL = "https://www.okx.com/api/v5/public/open-interest"
OKX_INSTRUMENTS_URL = "https://www.okx.com/api/v5/public/instruments"
OKX_CANDLES_URL = "https://www.okx.com/api/v5/market/candles"
OKX_OI_VOL_HIST_URL = "https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-volume"

LOW_CAP_MIN_USD = 5_000_000.0
LOW_CAP_MIN_GAIN_PCT = 1.5
LOW_CAP_MAX_GAIN_PCT = 5.0
LOW_CAP_VOL_MULTIPLIER = 2.0

BTC_M5_THRESHOLD_USD = 200.0
BTC_M5_COOLDOWN_SECONDS = 300

STABLECOIN_SYMBOLS = {
    "USDT",
    "USDC",
    "FDUSD",
    "TUSD",
    "BUSD",
    "DAI",
    "USDP",
    "USDD",
    "PYUSD",
    "USDE",
    "USDS",
    "USD1",
    "RLUSD",
    "EURC",
    "EURI",
}

VN_TZ = timezone(timedelta(hours=7))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("volume_spike_bot")


def load_config() -> dict[str, Any]:
    """Load configuration from .env file with sensible defaults."""
    load_dotenv(BASE_DIR / ".env")
    market_type = os.getenv("BINANCE_MARKET_TYPE", "spot").strip().lower()
    if market_type not in {"spot", "futures"}:
        logger.warning("BINANCE_MARKET_TYPE='%s' không hợp lệ, chuyển về 'spot'.", market_type)
        market_type = "spot"

    return {
        "telegram_token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
        "telegram_chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
        "min_market_cap_usd": float(os.getenv("MIN_MARKET_CAP_USD", "100000000")),
        "market_cap_refresh_hours": float(os.getenv("MARKET_CAP_REFRESH_HOURS", "8")),
        "min_open_interest_usd": float(os.getenv("MIN_OPEN_INTEREST_USD", "30000000")),
        "coinglass_api_key": os.getenv("COINGLASS_API_KEY", "").strip(),
        "market_type": market_type,
        "timeframe": os.getenv("TIMEFRAME", "15m").strip(),
        "volume_multiplier": float(os.getenv("VOLUME_MULTIPLIER", "2.0")),
        "min_candle_volume_usdt": float(os.getenv("MIN_CANDLE_VOLUME_USDT", "150000")),
        "check_interval_seconds": int(os.getenv("CHECK_INTERVAL_SECONDS", "300")),
        "cooldown_minutes": float(os.getenv("COOLDOWN_MINUTES", "60")),
        "request_delay_seconds": float(os.getenv("REQUEST_DELAY_SECONDS", "0.1")),
        # --- Cấu hình cảnh báo BTC tức thời (real-time, không cố định khung nến) ---
        "btc_poll_seconds": int(os.getenv("BTC_POLL_SECONDS", "2")),
        "btc_move_threshold_usd": float(os.getenv("BTC_MOVE_THRESHOLD_USD", "50")),
        "btc_move_threshold_pct": float(os.getenv("BTC_MOVE_THRESHOLD_PCT", "0.06")),
        # --- Cấu hình cảnh báo phe MUA / BÁN BTC khung M15 ---
        "btc_m15_dom_threshold_pct": float(os.getenv("BTC_M15_DOM_THRESHOLD_PCT", "58")),
        "btc_m15_dom_live_enabled": os.getenv("BTC_M15_DOM_LIVE_ENABLED", "true").strip().lower() == "true",
        "btc_m15_dom_live_threshold_pct": float(os.getenv("BTC_M15_DOM_LIVE_THRESHOLD_PCT", "62")),
        "btc_m15_dom_live_min_age_sec": int(os.getenv("BTC_M15_DOM_LIVE_MIN_AGE_SEC", "180")),
    }


def load_state() -> dict[str, Any]:
    """Load persisted cooldowns and cached market cap data from state.json."""
    default_state: dict[str, Any] = {
        "cooldowns": {},
        "market_cap_cache": {"updated_at": 0, "min_market_cap_usd": LOW_CAP_MIN_USD, "coins": {}},
        "oi_snapshots": {},
        "last_update_id": 0,
        "btc_m5_last_candle_ts": 0,
        "btc_ref_price": 0.0,
        "btc_ref_ts": 0.0,
        "btc_m15_dom_last_closed_ts": 0,
        "btc_m15_dom_last_live_ts": 0,
        "btc_m15_dom_last_side": "NEUTRAL",
        "btc_m15_dom_last_live_side": "NEUTRAL",
    }
    if not STATE_FILE.exists():
        return default_state
    try:
        with STATE_FILE.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_state
        data.setdefault("cooldowns", {})
        data.setdefault(
            "market_cap_cache",
            {"updated_at": 0, "min_market_cap_usd": LOW_CAP_MIN_USD, "coins": {}},
        )
        data.setdefault("oi_snapshots", {})
        data.setdefault("last_update_id", 0)
        data.setdefault("btc_m5_last_candle_ts", 0)
        data.setdefault("btc_ref_price", 0.0)
        data.setdefault("btc_ref_ts", 0.0)
        data.setdefault("btc_m15_dom_last_closed_ts", 0)
        data.setdefault("btc_m15_dom_last_live_ts", 0)
        data.setdefault("btc_m15_dom_last_side", "NEUTRAL")
        data.setdefault("btc_m15_dom_last_live_side", "NEUTRAL")
        return data
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("Không đọc được state.json (%s), dùng state mặc định.", exc)
        return default_state


def save_state(state: dict[str, Any]) -> None:
    """Persist state.json atomically and thread-safely to avoid corruption."""
    tmp_file = STATE_FILE.with_suffix(".tmp")
    with STATE_LOCK:
        try:
            payload = json.dumps(state, indent=2, ensure_ascii=False)
            with tmp_file.open("w", encoding="utf-8") as f:
                f.write(payload)
            tmp_file.replace(STATE_FILE)
        except OSError as exc:
            logger.error("Lỗi khi lưu state.json: %s", exc)


def create_http_session() -> requests.Session:
    """Create a requests.Session with browser-like User-Agent headers."""
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "Accept": "application/json",
        }
    )
    return session


def request_json_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 15,
    max_retries: int = 3,
) -> Any:
    """Perform GET request with rate-limit (429/418) and transient network retry."""
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)
            if resp.status_code in (429, 418):
                retry_after = float(resp.headers.get("Retry-After", 5 * attempt))
                logger.warning(
                    "Rate limit HTTP %s từ %s. Chờ %.1fs (lần %d/%d)...",
                    resp.status_code,
                    url,
                    retry_after,
                    attempt,
                    max_retries,
                )
                time.sleep(retry_after)
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == max_retries:
                raise
            wait_sec = 2 * attempt
            logger.warning(
                "Lỗi kết nối %s (%s). Thử lại sau %ds (%d/%d)...",
                url,
                exc,
                wait_sec,
                attempt,
                max_retries,
            )
            time.sleep(wait_sec)
    raise RuntimeError(f"Thất bại khi gọi {url}")


def fetch_coingecko_market_caps(
    session: requests.Session,
    min_market_cap_usd: float,
) -> dict[str, dict[str, Any]]:
    """Fetch coins from CoinGecko with market_cap >= min_market_cap_usd."""
    logger.info(
        "Đang lấy danh sách coin Market Cap >= $%s từ CoinGecko...",
        f"{min_market_cap_usd:,.0f}",
    )
    coins: dict[str, dict[str, Any]] = {}
    page = 1

    while page <= 10:
        data = request_json_with_retry(
            session,
            COINGECKO_MARKETS_URL,
            params={
                "vs_currency": "usd",
                "order": "market_cap_desc",
                "per_page": 250,
                "page": page,
                "sparkline": "false",
            },
            timeout=20,
            max_retries=4,
        )
        if not data:
            break

        reached_threshold = False
        for item in data:
            mcap = item.get("market_cap")
            if mcap is None or float(mcap) < min_market_cap_usd:
                reached_threshold = True
                continue

            symbol = str(item.get("symbol", "")).upper().strip()
            if not symbol or symbol in STABLECOIN_SYMBOLS:
                continue

            # CoinGecko is sorted desc by market_cap; keep highest-mcap coin per symbol
            if symbol not in coins:
                coins[symbol] = {
                    "id": item.get("id", ""),
                    "name": item.get("name", symbol),
                    "market_cap": float(mcap),
                }

        if reached_threshold or len(data) < 250:
            break

        page += 1
        time.sleep(1.5)

    logger.info("Đã lấy %d đồng coin đạt Market Cap >= $%s.", len(coins), f"{min_market_cap_usd:,.0f}")
    return coins


def get_market_cap_coins(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    force_refresh: bool = False,
) -> dict[str, dict[str, Any]]:
    """Return cached CoinGecko market cap map or refresh if expired."""
    cache = state.get("market_cap_cache", {})
    updated_at = float(cache.get("updated_at", 0))
    cached_coins = cache.get("coins", {})
    fetch_min_mcap = min(float(config["min_market_cap_usd"]), LOW_CAP_MIN_USD)
    cached_min_mcap = float(cache.get("min_market_cap_usd", config["min_market_cap_usd"]))
    refresh_seconds = config["market_cap_refresh_hours"] * 3600

    if (
        not force_refresh
        and cached_coins
        and cached_min_mcap <= fetch_min_mcap
        and (time.time() - updated_at) < refresh_seconds
    ):
        age_hours = (time.time() - updated_at) / 3600
        logger.info(
            "Dùng cache Market Cap (%d coin, cập nhật %.1f giờ trước).",
            len(cached_coins),
            age_hours,
        )
        return cached_coins

    try:
        fresh_coins = fetch_coingecko_market_caps(session, fetch_min_mcap)
        if fresh_coins:
            state["market_cap_cache"] = {
                "updated_at": time.time(),
                "min_market_cap_usd": fetch_min_mcap,
                "coins": fresh_coins,
            }
            save_state(state)
            return fresh_coins
    except Exception as exc:
        logger.error("Không thể cập nhật CoinGecko: %s", exc)
        if cached_coins:
            logger.warning("Sử dụng lại cache Market Cap cũ (%d coin).", len(cached_coins))
            return cached_coins
    return cached_coins


def fetch_binance_usdt_pairs(
    session: requests.Session,
    market_type: str,
) -> list[dict[str, str]]:
    """Fetch active USDT trading pairs from Binance Spot or Futures."""
    if market_type == "futures":
        url = f"{BINANCE_FUTURES_BASE}/fapi/v1/exchangeInfo"
        info = request_json_with_retry(session, url, timeout=20)
    else:
        try:
            info = request_json_with_retry(
                session, f"{BINANCE_SPOT_BASE}/api/v3/exchangeInfo", timeout=20
            )
        except requests.RequestException:
            info = request_json_with_retry(
                session, f"{BINANCE_SPOT_FALLBACK}/api/v3/exchangeInfo", timeout=20
            )
    pairs: list[dict[str, str]] = []

    for sym_info in info.get("symbols", []):
        if sym_info.get("status") != "TRADING":
            continue
        if sym_info.get("quoteAsset") != "USDT":
            continue
        if market_type == "futures" and sym_info.get("contractType") != "PERPETUAL":
            continue

        pairs.append(
            {
                "symbol": sym_info["symbol"],
                "base_asset": sym_info["baseAsset"].upper(),
            }
        )
    return pairs


def match_coins_with_binance(
    session: requests.Session,
    mcap_coins: dict[str, dict[str, Any]],
    market_type: str,
) -> list[dict[str, Any]]:
    """Cross-reference CoinGecko >=100M coins with active Binance USDT pairs."""
    binance_pairs = fetch_binance_usdt_pairs(session, market_type)
    matched: list[dict[str, Any]] = []

    for pair in binance_pairs:
        base = pair["base_asset"]
        coin_meta = mcap_coins.get(base)
        # Support Futures 1000x meme contracts like 1000PEPEUSDT -> PEPE
        if not coin_meta and base.startswith("1000"):
            coin_meta = mcap_coins.get(base[4:])

        if coin_meta:
            matched.append(
                {
                    "symbol": pair["symbol"],
                    "base_asset": base,
                    "name": coin_meta["name"],
                    "market_cap": coin_meta["market_cap"],
                }
            )

    matched.sort(key=lambda x: x["market_cap"], reverse=True)
    return matched


def analyze_volume_spike(
    session: requests.Session,
    symbol: str,
    config: dict[str, Any],
) -> dict[str, Any] | None:
    """
    Fetch klines from Binance and evaluate whether a volume spike occurred.
    Returns analysis dict (with 'is_spike' bool) or None if insufficient data.
    """
    if config["market_type"] == "futures":
        url = f"{BINANCE_FUTURES_BASE}/fapi/v1/klines"
    else:
        url = f"{BINANCE_SPOT_BASE}/api/v3/klines"

    klines = request_json_with_retry(
        session,
        url,
        params={
            "symbol": symbol,
            "interval": config["timeframe"],
            "limit": 22,
        },
        timeout=15,
    )
    if not isinstance(klines, list) or len(klines) < 22:
        return None

    # Compare current forming candle (klines[-1]) against prior 20 closed candles (klines[-21:-1])
    # and also check just-closed candle (klines[-2]) against prior 20 closed candles (klines[-22:-2]).
    candidates = [
        ("Nến hiện tại", klines[-1], klines[-21:-1]),
        ("Nến vừa đóng", klines[-2], klines[-22:-2]),
    ]

    best_result: dict[str, Any] | None = None
    for candle_label, target_candle, baseline_candles in candidates:
        avg_quote_vol = sum(float(c[7]) for c in baseline_candles) / len(baseline_candles)
        if avg_quote_vol <= 0:
            continue

        open_price = float(target_candle[1])
        high_price = float(target_candle[2])
        low_price = float(target_candle[3])
        close_price = float(target_candle[4])
        quote_vol = float(target_candle[7])
        ratio = quote_vol / avg_quote_vol
        pct_change = ((close_price - open_price) / open_price * 100.0) if open_price > 0 else 0.0
        range_pct = ((high_price - low_price) / open_price * 100.0) if open_price > 0 else 0.0

        is_spike = (
            ratio >= config["volume_multiplier"]
            and quote_vol >= config["min_candle_volume_usdt"]
        )

        result = {
            "symbol": symbol,
            "candle_label": candle_label,
            "open_price": open_price,
            "high_price": high_price,
            "low_price": low_price,
            "close_price": close_price,
            "pct_change": pct_change,
            "range_pct": range_pct,
            "quote_vol": quote_vol,
            "avg_quote_vol": avg_quote_vol,
            "ratio": ratio,
            "is_spike": is_spike,
        }
        if is_spike:
            return result
        if best_result is None or ratio > best_result["ratio"]:
            best_result = result

    return best_result


def format_market_cap(mcap_usd: float) -> str:
    """Format market cap cleanly in Billion / Million USD."""
    if mcap_usd >= 1_000_000_000:
        return f"${mcap_usd / 1_000_000_000:,.2f}B"
    return f"${mcap_usd / 1_000_000:,.2f}M"


def format_price(price: float) -> str:
    """Format crypto price with appropriate decimal precision."""
    if price >= 1000:
        return f"${price:,.2f}"
    if price >= 1:
        return f"${price:,.4f}"
    return f"${price:,.6f}"


def fetch_open_interest_coinglass(
    session: requests.Session,
    base_asset: str,
    api_key: str,
) -> dict[str, Any] | None:
    """Fetch total market Open Interest (USD) from CoinGlass API V4."""
    clean_symbol = base_asset[4:] if base_asset.startswith("1000") else base_asset
    try:
        resp = session.get(
            COINGLASS_OI_EXCHANGE_LIST_URL,
            params={"symbol": clean_symbol},
            headers={"CG-API-KEY": api_key},
            timeout=15,
        )
        resp.raise_for_status()
        payload = resp.json()
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        for row in rows:
            if str(row.get("exchange", "")).lower() == "all":
                return {
                    "open_interest_usd": float(row.get("open_interest_usd", 0) or 0),
                    "change_1h": row.get("open_interest_change_percent_1h"),
                    "change_24h": row.get("open_interest_change_percent_24h"),
                    "source": "CoinGlass",
                }
    except Exception as exc:
        logger.warning("Lỗi CoinGlass OI cho %s (%s) — fallback sang Binance Futures.", clean_symbol, exc)
    return None


def fetch_open_interest_binance(
    session: requests.Session,
    symbol: str,
    base_asset: str,
    spot_or_futures_price: float,
) -> dict[str, Any]:
    """Fetch Open Interest (USD) from Binance Futures Public API."""
    url = f"{BINANCE_FUTURES_BASE}/fapi/v1/openInterest"
    candidates = [(symbol, 1.0)]
    if not base_asset.startswith("1000"):
        candidates.append((f"1000{symbol}", 1000.0))

    for fut_symbol, price_scale in candidates:
        try:
            resp = session.get(url, params={"symbol": fut_symbol}, timeout=10)
            if resp.status_code in (400, 451):
                continue
            if resp.status_code in (429, 418):
                time.sleep(float(resp.headers.get("Retry-After", 3)))
                resp = session.get(url, params={"symbol": fut_symbol}, timeout=10)
            resp.raise_for_status()
            data = resp.json()
            oi_contracts = float(data.get("openInterest", 0) or 0)
            oi_usd = oi_contracts * spot_or_futures_price * price_scale
            return {
                "open_interest_usd": oi_usd,
                "change_1h": None,
                "change_24h": None,
                "source": "Binance Futures",
            }
        except requests.RequestException:
            continue

    # Fallback to OKX Public Perpetual OI (works globally, including GitHub Actions US IPs)
    clean_base = base_asset[4:] if base_asset.startswith("1000") else base_asset
    try:
        resp = session.get(
            OKX_OI_URL,
            params={"instType": "SWAP", "instId": f"{clean_base}-USDT-SWAP"},
            timeout=10,
        )
        if resp.status_code == 200:
            rows = resp.json().get("data", [])
            if rows:
                oi_usd = float(rows[0].get("oiUsd", 0) or 0)
                return {
                    "open_interest_usd": oi_usd,
                    "change_1h": None,
                    "change_24h": None,
                    "source": "OKX Futures",
                }
    except requests.RequestException:
        pass

    return {
        "open_interest_usd": 0.0,
        "change_1h": None,
        "change_24h": None,
        "source": "Futures OI (N/A)",
    }


def get_open_interest_usd(
    session: requests.Session,
    coin: dict[str, Any],
    price: float,
    config: dict[str, Any],
) -> dict[str, Any]:
    """Get Open Interest (USD) using CoinGlass (if key provided) or Binance Futures."""
    if config["coinglass_api_key"]:
        cg_oi = fetch_open_interest_coinglass(
            session, coin["base_asset"], config["coinglass_api_key"]
        )
        if cg_oi is not None:
            return cg_oi

    return fetch_open_interest_binance(
        session, coin["symbol"], coin["base_asset"], price
    )


def fetch_btc_benchmark(
    session: requests.Session,
    config: dict[str, Any],
) -> dict[str, Any] | None:
    """Fetch the just-closed BTCUSDT candle on the configured timeframe as volatility benchmark."""
    if config["market_type"] == "futures":
        url = f"{BINANCE_FUTURES_BASE}/fapi/v1/klines"
    else:
        url = f"{BINANCE_SPOT_BASE}/api/v3/klines"

    try:
        klines = request_json_with_retry(
            session,
            url,
            params={
                "symbol": "BTCUSDT",
                "interval": config["timeframe"],
                "limit": 3,
            },
            timeout=15,
        )
    except Exception as exc:
        logger.warning("Không lấy được nến benchmark BTCUSDT: %s", exc)
        return None

    if not isinstance(klines, list) or len(klines) < 2:
        logger.warning("Dữ liệu nến benchmark BTCUSDT không đủ.")
        return None

    closed_candle = klines[-2]
    open_price = float(closed_candle[1])
    high_price = float(closed_candle[2])
    low_price = float(closed_candle[3])
    close_price = float(closed_candle[4])
    quote_vol = float(closed_candle[7])
    pct_change = ((close_price - open_price) / open_price * 100.0) if open_price > 0 else 0.0
    range_pct = ((high_price - low_price) / open_price * 100.0) if open_price > 0 else 0.0

    return {
        "symbol": "BTCUSDT",
        "open_price": open_price,
        "high_price": high_price,
        "low_price": low_price,
        "close_price": close_price,
        "pct_change": pct_change,
        "range_pct": range_pct,
        "quote_vol": quote_vol,
    }


def compare_with_btc(
    analysis: dict[str, Any],
    btc_benchmark: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Compare a coin's price change and high-low range against BTCUSDT."""
    if not btc_benchmark:
        return None

    coin_pct = float(analysis["pct_change"])
    btc_pct = float(btc_benchmark["pct_change"])
    diff_pct = coin_pct - btc_pct

    coin_range = float(analysis.get("range_pct", 0.0))
    btc_range = float(btc_benchmark.get("range_pct", 0.0))
    range_ratio = (coin_range / btc_range) if btc_range > 0 else None
    abs_ratio = (abs(coin_pct) / abs(btc_pct)) if abs(btc_pct) > 0 else None

    is_stronger = abs(coin_pct) > abs(btc_pct)
    strength_label = "Biến động mạnh hơn BTC" if is_stronger else "Biến động yếu hơn BTC"

    return {
        "coin_pct": coin_pct,
        "btc_pct": btc_pct,
        "diff_pct": diff_pct,
        "coin_range": coin_range,
        "btc_range": btc_range,
        "range_ratio": range_ratio,
        "abs_ratio": abs_ratio,
        "is_stronger": is_stronger,
        "strength_label": strength_label,
    }


def format_btc_comparison(cmp_info: dict[str, Any] | None, html_mode: bool = False) -> str:
    """Format BTC comparison summary for logs or Telegram HTML alerts."""
    if not cmp_info:
        return "Không có dữ liệu BTC benchmark"

    ratio_part = (
        f"Biên độ H-L: {cmp_info['coin_range']:.2f}% vs {cmp_info['btc_range']:.2f}% ({cmp_info['range_ratio']:.2f}x)"
        if cmp_info["range_ratio"] is not None
        else f"Biên độ H-L: {cmp_info['coin_range']:.2f}% vs {cmp_info['btc_range']:.2f}%"
    )
    if html_mode:
        return (
            f"Coin {cmp_info['coin_pct']:+.2f}% | BTC {cmp_info['btc_pct']:+.2f}% "
            f"→ <b>{cmp_info['strength_label']}</b> ({cmp_info['diff_pct']:+.2f}% | {ratio_part})"
        )
    return (
        f"Coin {cmp_info['coin_pct']:+.2f}% | BTC {cmp_info['btc_pct']:+.2f}% "
        f"→ {cmp_info['strength_label']} ({cmp_info['diff_pct']:+.2f}% | {ratio_part})"
    )


def build_telegram_message(
    coin: dict[str, Any],
    analysis: dict[str, Any],
    oi_info: dict[str, Any],
    config: dict[str, Any],
    btc_cmp: dict[str, Any] | None = None,
) -> str:
    """Build HTML-formatted Telegram alert message."""
    symbol = html.escape(coin["symbol"])
    pct = analysis["pct_change"]
    trend_emoji = "🟢" if pct >= 0 else "🔴"
    direction_label = "🟢 TĂNG" if pct >= 0 else "🔴 GIẢM"
    sign = "+" if pct >= 0 else ""

    market_type = config["market_type"]
    tv_symbol = f"BINANCE:{symbol}.P" if market_type == "futures" else f"BINANCE:{symbol}"
    tv_url = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"

    base = coin["base_asset"]
    if market_type == "futures":
        binance_url = f"https://www.binance.com/en/futures/{symbol}"
    else:
        binance_url = f"https://www.binance.com/en/trade/{base}_USDT"

    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y (UTC+7)")

    oi_parts = [f"{format_market_cap(oi_info['open_interest_usd'])} ({html.escape(oi_info['source'])})"]
    extra_changes = []
    if oi_info.get("change_1h") is not None:
        extra_changes.append(f"1h: {float(oi_info['change_1h']):+.2f}%")
    if oi_info.get("change_24h") is not None:
        extra_changes.append(f"24h: {float(oi_info['change_24h']):+.2f}%")
    if extra_changes:
        oi_parts.append(f"[{' | '.join(extra_changes)}]")
    oi_line = " ".join(oi_parts)

    btc_line = (
        f"⚖️ <b>So với BTC:</b> {format_btc_comparison(btc_cmp, html_mode=True)}\n"
        if btc_cmp
        else ""
    )

    return (
        f"🚨 <b>CẢNH BÁO KÍCH VOLUME ({direction_label}): #{symbol}</b>\n\n"
        f"{trend_emoji} <b>Giá hiện tại:</b> {format_price(analysis['close_price'])} "
        f"(<b>{sign}{pct:.2f}%</b>)\n"
        f"{btc_line}"
        f"💰 <b>Market Cap:</b> {format_market_cap(coin['market_cap'])}\n"
        f"📈 <b>Open Interest (OI):</b> {oi_line}\n"
        f"📊 <b>Khung thời gian:</b> {html.escape(config['timeframe'])} ({analysis['candle_label']})\n"
        f"🔥 <b>Volume nến:</b> {analysis['quote_vol']:,.0f} USDT\n"
        f"📈 <b>Volume TB 20 nến:</b> {analysis['avg_quote_vol']:,.0f} USDT "
        f"(<b>Gấp {analysis['ratio']:.2f}x trung bình</b>)\n"
        f"⏰ <b>Thời gian:</b> {now_str}\n\n"
        f"🔗 <a href=\"{tv_url}\">Mở biểu đồ TradingView</a> | "
        f"<a href=\"{binance_url}\">Giao dịch Binance</a>"
    )


def send_telegram_alert(
    session: requests.Session,
    token: str,
    chat_id: str,
    message: str,
) -> bool:
    """Send HTML alert message via Telegram Bot API."""
    if not token or not chat_id:
        logger.warning(
            "Chưa cấu hình TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID trong .env — bỏ qua gửi Telegram."
        )
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        resp = session.post(
            url,
            json={
                "chat_id": chat_id,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        resp.raise_for_status()
        return True
    except requests.RequestException as exc:
        logger.error("Gửi tin nhắn Telegram thất bại (%s).", type(exc).__name__)
        return False


def is_in_cooldown(state: dict[str, Any], symbol: str, cooldown_minutes: float) -> bool:
    """Check whether symbol is still within anti-spam cooldown window."""
    last_sent = float(state.get("cooldowns", {}).get(symbol, 0))
    return (time.time() - last_sent) < (cooldown_minutes * 60)


def should_send_telegram_alert(
    analysis: dict[str, Any],
    btc_cmp: dict[str, Any] | None,
) -> tuple[bool, str]:
    """Verify stronger-than-BTC absolute price movement (up or down) before alerting."""
    if not btc_cmp:
        return False, "không có dữ liệu BTC benchmark để so sánh"

    coin_pct = float(analysis["pct_change"])
    btc_pct = float(btc_cmp["btc_pct"])
    if abs(coin_pct) <= abs(btc_pct):
        return (
            False,
            f"không biến động mạnh hơn BTC (|Coin| {abs(coin_pct):.2f}% <= |BTC| {abs(btc_pct):.2f}%)",
        )
    return True, ""


def fetch_futures_available_bases(session: requests.Session) -> tuple[set[str], set[str]]:
    """Return active USDT perpetual base assets on Binance Futures and OKX SWAP."""
    binance_bases: set[str] = set()
    okx_bases: set[str] = set()

    try:
        resp = session.get(f"{BINANCE_FUTURES_BASE}/fapi/v1/exchangeInfo", timeout=15)
        if resp.status_code == 200:
            for sym_info in resp.json().get("symbols", []):
                if (
                    sym_info.get("status") == "TRADING"
                    and sym_info.get("quoteAsset") == "USDT"
                    and sym_info.get("contractType") == "PERPETUAL"
                ):
                    base = sym_info.get("baseAsset", "").upper()
                    if base:
                        binance_bases.add(base)
                        if base.startswith("1000"):
                            binance_bases.add(base[4:])
    except requests.RequestException as exc:
        logger.warning("Không lấy được danh sách Binance Futures (%s), dùng fallback OKX.", exc)

    try:
        resp = session.get(OKX_INSTRUMENTS_URL, params={"instType": "SWAP"}, timeout=15)
        if resp.status_code == 200:
            for item in resp.json().get("data", []):
                if item.get("state") == "live" and str(item.get("instId", "")).endswith("-USDT-SWAP"):
                    base = str(item.get("ctValCcy") or item.get("instId", "").split("-")[0]).upper()
                    if base:
                        okx_bases.add(base)
    except requests.RequestException as exc:
        logger.warning("Không lấy được danh sách OKX SWAP (%s).", exc)

    return binance_bases, okx_bases


def fetch_okx_5m_klines(
    session: requests.Session,
    base_asset: str,
    limit: int = 25,
) -> list[list[Any]]:
    """Fetch 5m candles from OKX SWAP and normalize to Binance kline column positions."""
    clean_base = base_asset[4:] if base_asset.startswith("1000") else base_asset
    resp = session.get(
        OKX_CANDLES_URL,
        params={"instId": f"{clean_base}-USDT-SWAP", "bar": "5m", "limit": limit},
        timeout=12,
    )
    if resp.status_code != 200:
        return []
    rows = resp.json().get("data", [])
    if not rows:
        return []

    # OKX returns newest-first: [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]
    normalized: list[list[Any]] = []
    for r in reversed(rows):
        quote_vol = r[7] if len(r) > 7 else 0
        normalized.append([r[0], r[1], r[2], r[3], r[4], r[5], 0, quote_vol])
    return normalized


def analyze_low_cap_5m(
    session: requests.Session,
    symbol: str,
    base_asset: str,
    has_binance_spot: bool,
    has_binance_fut: bool,
    has_okx_swap: bool,
) -> dict[str, Any] | None:
    """Scan the 3 most recent closed 5m candles for >=8% move/range and >=2.0x volume."""
    klines: list[list[Any]] = []
    kline_source = ""

    if has_binance_spot:
        try:
            data = request_json_with_retry(
                session,
                f"{BINANCE_SPOT_BASE}/api/v3/klines",
                params={"symbol": symbol, "interval": "5m", "limit": 25},
                timeout=12,
                max_retries=2,
            )
            if isinstance(data, list) and len(data) >= 22:
                klines = data
                kline_source = "Binance Spot"
        except Exception:
            pass

    if not klines and has_binance_fut:
        try:
            resp = session.get(
                f"{BINANCE_FUTURES_BASE}/fapi/v1/klines",
                params={"symbol": symbol, "interval": "5m", "limit": 25},
                timeout=10,
            )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list) and len(data) >= 22:
                    klines = data
                    kline_source = "Binance Futures"
        except requests.RequestException:
            pass

    if not klines and has_okx_swap:
        try:
            data = fetch_okx_5m_klines(session, base_asset, limit=25)
            if len(data) >= 22:
                klines = data
                kline_source = "OKX SWAP"
        except requests.RequestException:
            pass

    if len(klines) < 22:
        return None

    # Check up to 3 most recent closed candles: klines[-2], klines[-3], klines[-4]
    max_offsets = min(3, len(klines) - 21)
    for offset in range(1, max_offsets + 1):
        idx = -1 - offset
        target_candle = klines[idx]
        baseline_candles = klines[idx - 20 : idx]
        if len(baseline_candles) < 20:
            continue

        avg_quote_vol = sum(float(c[7]) for c in baseline_candles) / 20.0
        if avg_quote_vol <= 0:
            continue

        open_price = float(target_candle[1])
        high_price = float(target_candle[2])
        low_price = float(target_candle[3])
        close_price = float(target_candle[4])
        quote_vol = float(target_candle[7])
        if open_price <= 0:
            continue

        pct_change = (close_price - open_price) / open_price * 100.0
        range_pct = (high_price - low_price) / open_price * 100.0
        ratio = quote_vol / avg_quote_vol

        if LOW_CAP_MIN_GAIN_PCT <= pct_change <= LOW_CAP_MAX_GAIN_PCT and ratio >= LOW_CAP_VOL_MULTIPLIER:
            return {
                "symbol": symbol,
                "candle_ago": offset,
                "kline_source": kline_source,
                "open_price": open_price,
                "high_price": high_price,
                "low_price": low_price,
                "close_price": close_price,
                "pct_change": pct_change,
                "range_pct": range_pct,
                "quote_vol": quote_vol,
                "avg_quote_vol": avg_quote_vol,
                "ratio": ratio,
            }
    return None


def get_oi_change_5m(
    session: requests.Session,
    symbol: str,
    base_asset: str,
    price: float,
    state: dict[str, Any],
) -> dict[str, Any]:
    """Fetch 5m OI change % via Binance openInterestHist, OKX OI history, or state.json snapshots."""
    clean_base = base_asset[4:] if base_asset.startswith("1000") else base_asset
    fut_candidates = [symbol]
    if not base_asset.startswith("1000"):
        fut_candidates.append(f"1000{symbol}")

    # 1) Try Binance Futures openInterestHist (5m)
    for fut_sym in fut_candidates:
        try:
            resp = session.get(
                BINANCE_OI_HIST_URL,
                params={"symbol": fut_sym, "period": "5m", "limit": 4},
                timeout=10,
            )
            if resp.status_code == 200:
                rows = resp.json()
                if isinstance(rows, list) and len(rows) >= 2:
                    prev_oi = float(rows[-2].get("sumOpenInterestValue", 0) or 0)
                    curr_oi = float(rows[-1].get("sumOpenInterestValue", 0) or 0)
                    if prev_oi > 0 and curr_oi > 0:
                        oi_change_pct = (curr_oi - prev_oi) / prev_oi * 100.0
                        state.setdefault("oi_snapshots", {})[symbol] = {
                            "oi_usd": curr_oi,
                            "ts": time.time(),
                        }
                        save_state(state)
                        return {
                            "open_interest_usd": curr_oi,
                            "oi_change_pct": oi_change_pct,
                            "source": "Binance Futures 5m Hist",
                        }
        except requests.RequestException:
            continue

    # 2) Try OKX Public 5m Open Interest History
    try:
        resp = session.get(
            OKX_OI_VOL_HIST_URL,
            params={"ccy": clean_base, "period": "5m"},
            timeout=10,
        )
        if resp.status_code == 200:
            rows = resp.json().get("data", [])
            if isinstance(rows, list) and len(rows) >= 2:
                curr_oi = float(rows[0][1] or 0)
                prev_oi = float(rows[1][1] or 0)
                if prev_oi > 0 and curr_oi > 0:
                    oi_change_pct = (curr_oi - prev_oi) / prev_oi * 100.0
                    state.setdefault("oi_snapshots", {})[symbol] = {
                        "oi_usd": curr_oi,
                        "ts": time.time(),
                    }
                    save_state(state)
                    return {
                        "open_interest_usd": curr_oi,
                        "oi_change_pct": oi_change_pct,
                        "source": "OKX 5m Hist",
                    }
    except requests.RequestException:
        pass

    # 3) Fallback: Current OI (Binance/OKX) compared against state.json snapshot
    curr_info = fetch_open_interest_binance(session, symbol, base_asset, price)
    curr_oi = float(curr_info.get("open_interest_usd", 0) or 0)
    snapshots = state.setdefault("oi_snapshots", {})
    prev_snap = snapshots.get(symbol)
    oi_change_pct: float | None = None
    if curr_oi > 0:
        if isinstance(prev_snap, dict) and float(prev_snap.get("oi_usd", 0)) > 0:
            prev_oi = float(prev_snap["oi_usd"])
            oi_change_pct = (curr_oi - prev_oi) / prev_oi * 100.0
        snapshots[symbol] = {"oi_usd": curr_oi, "ts": time.time()}
        save_state(state)

    return {
        "open_interest_usd": curr_oi,
        "oi_change_pct": oi_change_pct,
        "source": f"{curr_info['source']} (Snapshot)",
    }


def build_low_cap_telegram_message(
    coin: dict[str, Any],
    analysis: dict[str, Any],
    oi_info: dict[str, Any],
) -> str:
    """Build HTML-formatted Telegram alert message for Low-Cap 5m volatility + OI spike."""
    symbol = html.escape(coin["symbol"])
    pct = analysis["pct_change"]
    trend_emoji = "🟢" if pct >= 0 else "🔴"
    sign = "+" if pct >= 0 else ""
    oi_chg = oi_info["oi_change_pct"]
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y (UTC+7)")

    base = coin["base_asset"]
    tv_url = f"https://www.tradingview.com/chart/?symbol=BINANCE:{symbol}"
    binance_url = f"https://www.binance.com/en/trade/{base}_USDT"

    return (
        f"🚨 <b>[LOW-CAP 5m] CHỚM ĐẨY (+1.5%..+5.0%) + OI TĂNG: #{symbol}</b>\n\n"
        f"{trend_emoji} <b>Giá hiện tại:</b> {format_price(analysis['close_price'])} "
        f"(<b>{sign}{pct:.2f}%</b>)\n"
        f"📏 <b>Biên độ H-L (5m):</b> {analysis['range_pct']:.2f}% (nến -{analysis['candle_ago']})\n"
        f"💰 <b>Market Cap:</b> {format_market_cap(coin['market_cap'])}\n"
        f"📈 <b>OI tăng (5m):</b> <b>{oi_chg:+.2f}%</b> "
        f"({format_market_cap(oi_info['open_interest_usd'])} - {html.escape(oi_info['source'])})\n"
        f"🔥 <b>Volume nến 5m:</b> {analysis['quote_vol']:,.0f} USDT "
        f"(<b>Gấp {analysis['ratio']:.2f}x trung bình</b>)\n"
        f"⏰ <b>Thời gian:</b> {now_str}\n\n"
        f"🔗 <a href=\"{tv_url}\">Mở biểu đồ TradingView</a> | "
        f"<a href=\"{binance_url}\">Giao dịch Binance</a>"
    )


def run_low_cap_scan_cycle(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    mcap_coins: dict[str, dict[str, Any]],
    binance_spot_pairs: list[dict[str, str]],
    test_mode: bool = False,
) -> None:
    """Secondary scan for $5M-$100M coins with Futures, >=8% 5m move/range, >=2x vol, and OI > 0%."""
    low_cap_coins = {
        sym: meta
        for sym, meta in mcap_coins.items()
        if LOW_CAP_MIN_USD <= meta["market_cap"] < config["min_market_cap_usd"]
    }
    if not low_cap_coins:
        logger.info("[LOW-CAP 5m] Không có coin nào trong vùng $5M - $100M.")
        return

    binance_fut_bases, okx_swap_bases = fetch_futures_available_bases(session)
    spot_map = {p["base_asset"]: p["symbol"] for p in binance_spot_pairs}

    candidates: list[dict[str, Any]] = []
    for base, meta in low_cap_coins.items():
        has_spot = base in spot_map
        has_fut = base in binance_fut_bases
        has_okx = base in okx_swap_bases
        if not (has_fut or has_okx):
            continue
        if not (has_spot or has_fut or has_okx):
            continue
        candidates.append(
            {
                "symbol": spot_map.get(base, f"{base}USDT"),
                "base_asset": base,
                "name": meta["name"],
                "market_cap": meta["market_cap"],
                "has_spot": has_spot,
                "has_fut": has_fut,
                "has_okx": has_okx,
            }
        )

    candidates.sort(key=lambda x: x["market_cap"], reverse=True)
    logger.info(
        "[LOW-CAP 5m] Bắt đầu quét %d coin ($5M <= MCap < $100M) có hợp đồng Futures (Binance/OKX)...",
        len(candidates),
    )

    matched_vol_price = 0
    sent_count = 0
    for coin in candidates:
        symbol = coin["symbol"]
        try:
            analysis = analyze_low_cap_5m(
                session,
                symbol,
                coin["base_asset"],
                coin["has_spot"],
                coin["has_fut"],
                coin["has_okx"],
            )
            if not analysis:
                time.sleep(config["request_delay_seconds"])
                continue

            matched_vol_price += 1
            oi_info = get_oi_change_5m(
                session,
                symbol,
                coin["base_asset"],
                analysis["close_price"],
                state,
            )
            oi_chg = oi_info.get("oi_change_pct")

            logger.info(
                "[LOW-CAP 5m] ĐẠT BIẾN ĐỘNG + VOL: %s | MCap: %s | Giá: %s (%+.2f%%) | H-L: %.2f%% | Vol: %.2fx (%s) | OI: %s (%s)",
                symbol,
                format_market_cap(coin["market_cap"]),
                format_price(analysis["close_price"]),
                analysis["pct_change"],
                analysis["range_pct"],
                analysis["ratio"],
                analysis["kline_source"],
                f"{oi_chg:+.2f}%" if oi_chg is not None else "N/A",
                oi_info["source"],
            )

            if oi_chg is None or oi_chg <= 0:
                logger.info(
                    "[LOW-CAP 5m] Không gửi Telegram cho %s: OI không tăng đồng pha (%s).",
                    symbol,
                    f"{oi_chg:+.2f}%" if oi_chg is not None else "chưa đủ dữ liệu lịch sử",
                )
                continue

            cooldown_key = f"LOWCAP:{symbol}"
            if is_in_cooldown(state, cooldown_key, config["cooldown_minutes"]):
                logger.info("[LOW-CAP 5m] Bỏ qua %s vì đang trong cooldown 60 phút.", symbol)
                continue

            msg = build_low_cap_telegram_message(coin, analysis, oi_info)
            sent = send_telegram_alert(
                session,
                config["telegram_token"],
                config["telegram_chat_id"],
                msg,
            )
            if sent:
                state["cooldowns"][cooldown_key] = time.time()
                save_state(state)
                sent_count += 1
                logger.info("[LOW-CAP 5m] Đã gửi cảnh báo Telegram cho %s.", symbol)
            elif test_mode:
                logger.info("[LOW-CAP 5m] Nội dung cảnh báo mẫu cho %s:\n%s", symbol, msg)
        except Exception as exc:
            logger.warning("[LOW-CAP 5m] Lỗi khi kiểm tra %s: %s", symbol, exc)

        time.sleep(config["request_delay_seconds"])

    logger.info(
        "[LOW-CAP 5m] Hoàn tất: %d coin tăng sớm (1.5%%-5.0%%) + Vol >= 2.0x, %d cảnh báo đã gửi Telegram.",
        matched_vol_price,
        sent_count,
    )


def handle_telegram_commands(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    matched_count: int,
    btc_benchmark: dict[str, Any] | None,
) -> None:
    """Poll Telegram getUpdates once and respond to /jungh health-check commands."""
    token = config.get("telegram_token", "")
    chat_id = str(config.get("telegram_chat_id", "")).strip()
    if not token or not chat_id:
        return

    last_update_id = int(state.get("last_update_id", 0) or 0)
    url = f"https://api.telegram.org/bot{token}/getUpdates"
    try:
        resp = session.get(
            url,
            params={"offset": last_update_id + 1, "timeout": 0},
            timeout=10,
        )
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:
        logger.warning("Không thể kiểm tra lệnh Telegram (getUpdates): %s", type(exc).__name__)
        return

    updates = payload.get("result", []) if isinstance(payload, dict) else []
    if not updates:
        logger.info("Không có lệnh Telegram mới.")
        return

    max_update_id = last_update_id
    should_reply_jungh = False
    for upd in updates:
        upd_id = int(upd.get("update_id", 0) or 0)
        if upd_id > max_update_id:
            max_update_id = upd_id

        msg = upd.get("message") or upd.get("edited_message") or {}
        msg_chat_id = str(msg.get("chat", {}).get("id", "")).strip()
        if msg_chat_id != chat_id:
            continue

        text = str(msg.get("text", "")).strip().lower()
        cmd = text.split("@", 1)[0]
        if cmd in {"/jungh", "jungh"}:
            should_reply_jungh = True

    if max_update_id > last_update_id:
        state["last_update_id"] = max_update_id
        save_state(state)

    if should_reply_jungh:
        now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y")
        btc_str = (
            f"{format_price(btc_benchmark['close_price'])} ({btc_benchmark['pct_change']:+.2f}%)"
            if btc_benchmark
            else "N/A"
        )
        reply_text = (
            f"✅ <b>[JUNGH] Bot vẫn đang hoạt động bình thường</b> | "
            f"Giờ VN: {now_str} | "
            f"BTC {html.escape(config['timeframe'])}: {btc_str} | "
            f"Trạng thái: Đang quét {matched_count} cặp coin."
        )
        if send_telegram_alert(session, token, chat_id, reply_text):
            logger.info("Đã phản hồi lệnh /jungh về Telegram.")


def check_btc_m5_alert(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    test_mode: bool = False,
) -> None:
    """Alert Telegram when BTCUSDT 5m candle moves >= $200 (H-L range or |O-C|)."""
    if config["market_type"] == "futures":
        url = f"{BINANCE_FUTURES_BASE}/fapi/v1/klines"
    else:
        url = f"{BINANCE_SPOT_BASE}/api/v3/klines"

    try:
        klines = request_json_with_retry(
            session,
            url,
            params={"symbol": "BTCUSDT", "interval": "5m", "limit": 3},
            timeout=12,
        )
    except Exception as exc:
        logger.warning("[BTC M5] Không lấy được nến 5m BTCUSDT: %s", exc)
        return

    if not isinstance(klines, list) or len(klines) < 2:
        return

    # Check forming candle first (klines[-1]), then just-closed candle (klines[-2])
    candidates = [("Nến đang chạy", klines[-1]), ("Nến vừa đóng", klines[-2])]
    latest_open = float(klines[-1][1])
    latest_high = float(klines[-1][2])
    latest_low = float(klines[-1][3])
    latest_close = float(klines[-1][4])
    logger.info(
        "[BTC M5] Giá: %s | Nến hiện tại H-L: $%.2f | O-C: %+.2f USD",
        format_price(latest_close),
        abs(latest_high - latest_low),
        latest_close - latest_open,
    )

    triggered: dict[str, Any] | None = None
    for label, c in candidates:
        open_ts = int(c[0])
        open_p = float(c[1])
        high_p = float(c[2])
        low_p = float(c[3])
        close_p = float(c[4])
        hl_range = abs(high_p - low_p)
        oc_diff = close_p - open_p
        if hl_range >= BTC_M5_THRESHOLD_USD or abs(oc_diff) >= BTC_M5_THRESHOLD_USD:
            triggered = {
                "label": label,
                "open_ts": open_ts,
                "open_p": open_p,
                "high_p": high_p,
                "low_p": low_p,
                "close_p": close_p,
                "hl_range": hl_range,
                "oc_diff": oc_diff,
            }
            break

    if not triggered:
        return

    last_candle_ts = int(state.get("btc_m5_last_candle_ts", 0) or 0)
    last_sent_ts = float(state.get("cooldowns", {}).get("BTC_M5", 0) or 0)
    if triggered["open_ts"] == last_candle_ts or (time.time() - last_sent_ts) < BTC_M5_COOLDOWN_SECONDS:
        logger.info("[BTC M5] Đạt ngưỡng $200 nhưng đang trong cooldown / đã báo cây nến này — bỏ qua.")
        return

    oc_diff = triggered["oc_diff"]
    direction_label = "🟢 TĂNG" if oc_diff >= 0 else "🔴 GIẢM"
    diff_sign = "+" if oc_diff >= 0 else "-"
    diff_str = f"{diff_sign}${abs(oc_diff):,.2f}"
    pct_change = (oc_diff / triggered["open_p"] * 100.0) if triggered["open_p"] > 0 else 0.0
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y (UTC+7)")

    tv_symbol = "BINANCE:BTCUSDT.P" if config["market_type"] == "futures" else "BINANCE:BTCUSDT"
    tv_url = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"

    msg = (
        f"🚨 <b>CẢNH BÁO BTC M5 ({direction_label})</b>\n\n"
        f"💵 <b>Giá hiện tại:</b> {format_price(triggered['close_p'])}\n"
        f"📊 <b>Chênh lệch (O → C):</b> <b>{diff_str}</b> ({pct_change:+.2f}%)\n"
        f"📏 <b>Biên độ (H - L):</b> ${triggered['hl_range']:,.2f} "
        f"({format_price(triggered['low_p'])} → {format_price(triggered['high_p'])})\n"
        f"🕯️ <b>Nến M5:</b> {triggered['label']}\n"
        f"⏰ <b>Thời gian:</b> {now_str}\n\n"
        f"🔗 <a href=\"{tv_url}\">Mở biểu đồ BTCUSDT TradingView</a>"
    )

    sent = send_telegram_alert(
        session,
        config["telegram_token"],
        config["telegram_chat_id"],
        msg,
    )
    if sent:
        state["btc_m5_last_candle_ts"] = triggered["open_ts"]
        state.setdefault("cooldowns", {})["BTC_M5"] = time.time()
        save_state(state)
        logger.info("[BTC M5] Đã gửi cảnh báo Telegram (%s | %s).", direction_label, diff_str)
    elif test_mode:
        logger.info("[BTC M5] Nội dung cảnh báo mẫu:\n%s", msg)


def fetch_btc_realtime_price(
    session: requests.Session,
    market_type: str,
) -> float | None:
    """Fetch latest BTCUSDT price with fallback across Spot Vision, Spot API, and Futures."""
    if market_type == "futures":
        urls = [
            f"{BINANCE_FUTURES_BASE}/fapi/v1/ticker/price",
            f"{BINANCE_SPOT_BASE}/api/v3/ticker/price",
            f"{BINANCE_SPOT_FALLBACK}/api/v3/ticker/price",
        ]
    else:
        urls = [
            f"{BINANCE_SPOT_BASE}/api/v3/ticker/price",
            f"{BINANCE_SPOT_FALLBACK}/api/v3/ticker/price",
            f"{BINANCE_FUTURES_BASE}/fapi/v1/ticker/price",
        ]

    for url in urls:
        try:
            resp = session.get(url, params={"symbol": "BTCUSDT"}, timeout=6)
            resp.raise_for_status()
            return float(resp.json()["price"])
        except Exception:
            continue
    return None


def check_btc_realtime_alert(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    test_mode: bool = False,
) -> None:
    """Alert Telegram when BTCUSDT moves >= threshold USD or % relative to btc_ref_price."""
    curr_price = fetch_btc_realtime_price(session, config["market_type"])
    if curr_price is None:
        logger.warning("[BTC REALTIME] Không lấy được giá BTCUSDT từ các endpoint Binance.")
        return

    with STATE_LOCK:
        ref_price = float(state.get("btc_ref_price", 0.0) or 0.0)
        ref_ts = float(state.get("btc_ref_ts", 0.0) or 0.0)
        if ref_price <= 0:
            state["btc_ref_price"] = curr_price
            state["btc_ref_ts"] = time.time()
            need_init_save = True
        else:
            need_init_save = False

    if need_init_save:
        save_state(state)
        logger.info("[BTC REALTIME] Khởi tạo giá tham chiếu: %s", format_price(curr_price))
        return

    diff_usd = curr_price - ref_price
    abs_diff_usd = abs(diff_usd)
    diff_pct = (diff_usd / ref_price) * 100.0
    abs_diff_pct = abs(diff_pct)

    if abs_diff_usd < config["btc_move_threshold_usd"] and abs_diff_pct < config["btc_move_threshold_pct"]:
        return

    direction_label = "🟢 TĂNG" if diff_usd >= 0 else "🔴 GIẢM"
    diff_sign = "+" if diff_usd >= 0 else "-"
    diff_str = f"{diff_sign}${abs_diff_usd:,.2f}"
    elapsed_sec = int(max(0, time.time() - ref_ts)) if ref_ts > 0 else 0
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y (UTC+7)")

    tv_symbol = "BINANCE:BTCUSDT.P" if config["market_type"] == "futures" else "BINANCE:BTCUSDT"
    tv_url = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"

    msg = (
        f"⚡ <b>CẢNH BÁO BTC TỨC THỜI ({direction_label})</b>\n\n"
        f"💵 <b>Giá hiện tại:</b> {format_price(curr_price)}\n"
        f"📌 <b>Giá tham chiếu:</b> {format_price(ref_price)}\n"
        f"📊 <b>Biến động:</b> <b>{diff_str}</b> (<b>{diff_pct:+.2f}%</b>)\n"
        f"⏱️ <b>Khoảng thời gian:</b> {elapsed_sec}s\n"
        f"⏰ <b>Thời gian:</b> {now_str}\n\n"
        f"🔗 <a href=\"{tv_url}\">Mở biểu đồ BTCUSDT TradingView</a>"
    )

    sent = send_telegram_alert(
        session,
        config["telegram_token"],
        config["telegram_chat_id"],
        msg,
    )
    if sent:
        with STATE_LOCK:
            state["btc_ref_price"] = curr_price
            state["btc_ref_ts"] = time.time()
        save_state(state)
        logger.info("[BTC REALTIME] Đã gửi cảnh báo Telegram (%s | %s | %+.2f%%).", direction_label, diff_str, diff_pct)
    elif test_mode:
        logger.info("[BTC REALTIME] Nội dung cảnh báo mẫu:\n%s", msg)


def btc_realtime_worker(state: dict[str, Any], config: dict[str, Any]) -> None:
    """Dedicated background thread polling BTCUSDT every btc_poll_seconds without blocking."""
    btc_session = create_http_session()
    poll_interval = max(1, int(config["btc_poll_seconds"]))
    logger.info("[BTC REALTIME] Luồng nền đã khởi động (kiểm tra mỗi %ds).", poll_interval)
    while True:
        try:
            check_btc_realtime_alert(btc_session, state, config, test_mode=False)
        except Exception as exc:
            logger.warning("[BTC REALTIME] Lỗi luồng nền: %s", exc)
        time.sleep(poll_interval)


def fetch_futures_taker_ratio_15m(
    session: requests.Session,
    symbol: str = "BTCUSDT",
) -> dict[str, float] | None:
    """Fetch latest 15m Futures taker buy/sell ratio from Binance Futures Data API."""
    try:
        resp = session.get(
            f"{BINANCE_FUTURES_BASE}/futures/data/takerlongshortRatio",
            params={"symbol": symbol, "period": "15m", "limit": 2},
            timeout=10,
        )
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list) or not rows:
            return None
        latest = rows[-1]
        return {
            "buySellRatio": float(latest.get("buySellRatio", 0) or 0),
            "buyVol": float(latest.get("buyVol", 0) or 0),
            "sellVol": float(latest.get("sellVol", 0) or 0),
        }
    except Exception:
        return None


def _parse_btc_m15_dominance_candle(kline: list[Any], threshold_pct: float) -> dict[str, Any] | None:
    """Parse a Binance kline into active buyer/seller dominance metrics."""
    open_ts = int(kline[0])
    open_price = float(kline[1])
    close_price = float(kline[4])
    total_vol = float(kline[7])
    buy_vol = float(kline[10])
    if total_vol <= 0 or buy_vol <= 0:
        return None

    sell_vol = max(0.0, total_vol - buy_vol)
    delta_usdt = buy_vol - sell_vol
    buy_pct = (buy_vol / total_vol) * 100.0
    sell_pct = 100.0 - buy_pct
    candle_pct = ((close_price - open_price) / open_price * 100.0) if open_price > 0 else 0.0

    if buy_pct >= threshold_pct:
        side = "BUY"
    elif sell_pct >= threshold_pct:
        side = "SELL"
    else:
        side = "NEUTRAL"

    return {
        "open_ts": open_ts,
        "open_price": open_price,
        "close_price": close_price,
        "candle_pct": candle_pct,
        "total_vol": total_vol,
        "buy_vol": buy_vol,
        "sell_vol": sell_vol,
        "delta_usdt": delta_usdt,
        "buy_pct": buy_pct,
        "sell_pct": sell_pct,
        "side": side,
    }


def _build_btc_m15_dom_message(
    metrics: dict[str, Any],
    stage_label: str,
    transition_label: str,
    taker_ratio: dict[str, float] | None,
    market_type: str,
) -> str:
    """Build HTML-formatted Telegram message for BTC M15 buyer/seller dominance."""
    side = metrics["side"]
    if side == "BUY":
        title = "🟢 <b>[BTC M15] PHE MUA CHIẾM ƯU THẾ</b>"
    else:
        title = "🔴 <b>[BTC M15] PHE BÁN CHIẾM ƯU THẾ</b>"

    delta = metrics["delta_usdt"]
    delta_str = f"+${delta:,.0f}" if delta >= 0 else f"-${abs(delta):,.0f}"
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y (UTC+7)")

    tv_symbol = "BINANCE:BTCUSDT.P" if market_type == "futures" else "BINANCE:BTCUSDT"
    tv_url = f"https://www.tradingview.com/chart/?symbol={tv_symbol}"
    binance_url = (
        "https://www.binance.com/en/futures/BTCUSDT"
        if market_type == "futures"
        else "https://www.binance.com/en/trade/BTC_USDT"
    )

    ratio_line = ""
    if taker_ratio is not None:
        ratio_line = (
            f"📊 <b>Futures Taker Buy/Sell Ratio:</b> {taker_ratio['buySellRatio']:.3f}\n"
        )

    return (
        f"{title}\n"
        f"<i>[{stage_label}] • {transition_label}</i>\n\n"
        f"💵 <b>Giá hiện tại:</b> {format_price(metrics['close_price'])} "
        f"(<b>{metrics['candle_pct']:+.2f}%</b>)\n"
        f"🟢 <b>Mua chủ động:</b> ${metrics['buy_vol']:,.0f} (<b>{metrics['buy_pct']:.1f}%</b>)\n"
        f"🔴 <b>Bán chủ động:</b> ${metrics['sell_vol']:,.0f} (<b>{metrics['sell_pct']:.1f}%</b>)\n"
        f"⚖️ <b>Delta ròng:</b> <b>{delta_str}</b>\n"
        f"{ratio_line}"
        f"⏰ <b>Thời gian:</b> {now_str}\n\n"
        f"🔗 <a href=\"{tv_url}\">Mở biểu đồ TradingView</a> | "
        f"<a href=\"{binance_url}\">Giao dịch Binance</a>"
    )


def check_btc_m15_dominance_alert(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    test_mode: bool = False,
) -> None:
    """Check BTCUSDT M15 closed & live candles for buyer/seller dominance."""
    if config["market_type"] == "futures":
        try:
            klines = request_json_with_retry(
                session,
                f"{BINANCE_FUTURES_BASE}/fapi/v1/klines",
                params={"symbol": "BTCUSDT", "interval": "15m", "limit": 3},
                timeout=12,
                max_retries=2,
            )
        except Exception as exc:
            logger.warning("[BTC M15 DOM] Không lấy được nến Futures M15: %s", exc)
            return
    else:
        try:
            klines = request_json_with_retry(
                session,
                f"{BINANCE_SPOT_BASE}/api/v3/klines",
                params={"symbol": "BTCUSDT", "interval": "15m", "limit": 3},
                timeout=12,
                max_retries=2,
            )
        except Exception:
            try:
                klines = request_json_with_retry(
                    session,
                    f"{BINANCE_SPOT_FALLBACK}/api/v3/klines",
                    params={"symbol": "BTCUSDT", "interval": "15m", "limit": 3},
                    timeout=12,
                    max_retries=2,
                )
            except Exception as exc:
                logger.warning("[BTC M15 DOM] Không lấy được nến Spot M15: %s", exc)
                return

    if not isinstance(klines, list) or len(klines) < 2:
        return

    taker_ratio = fetch_futures_taker_ratio_15m(session, "BTCUSDT")
    ratio_str = f"{taker_ratio['buySellRatio']:.3f}" if taker_ratio else "N/A"

    # 1) Evaluate just-closed candle klines[-2]
    closed_metrics = _parse_btc_m15_dominance_candle(
        klines[-2], config["btc_m15_dom_threshold_pct"]
    )
    if closed_metrics:
        logger.info(
            "[BTC M15 DOM] Nến đóng: Mua %.1f%% | Bán %.1f%% | Delta %s USDT | Ratio %s | Side %s",
            closed_metrics["buy_pct"],
            closed_metrics["sell_pct"],
            f"{closed_metrics['delta_usdt']:+,.0f}",
            ratio_str,
            closed_metrics["side"],
        )
        with STATE_LOCK:
            last_closed_ts = int(state.get("btc_m15_dom_last_closed_ts", 0) or 0)
            last_side = str(state.get("btc_m15_dom_last_side", "NEUTRAL"))

        if closed_metrics["open_ts"] != last_closed_ts:
            side = closed_metrics["side"]
            if side in ("BUY", "SELL"):
                if last_side != "NEUTRAL" and side != last_side:
                    transition_label = (
                        "🔄 ĐẢO CHIỀU TỪ BÁN → MUA"
                        if side == "BUY"
                        else "🔄 ĐẢO CHIỀU TỪ MUA → BÁN"
                    )
                else:
                    transition_label = "➡️ TIẾP DIỄN"

                msg = _build_btc_m15_dom_message(
                    closed_metrics,
                    "Nến vừa đóng",
                    transition_label,
                    taker_ratio,
                    config["market_type"],
                )
                sent = send_telegram_alert(
                    session,
                    config["telegram_token"],
                    config["telegram_chat_id"],
                    msg,
                )
                if sent:
                    logger.info("[BTC M15 DOM] Đã gửi cảnh báo nến đóng (%s | %s).", side, transition_label)
                elif test_mode:
                    logger.info("[BTC M15 DOM] Mẫu cảnh báo nến đóng:\n%s", msg)

            with STATE_LOCK:
                state["btc_m15_dom_last_closed_ts"] = closed_metrics["open_ts"]
                state["btc_m15_dom_last_side"] = side
            save_state(state)

    # 2) Evaluate live forming candle klines[-1]
    if not config["btc_m15_dom_live_enabled"]:
        return

    live_metrics = _parse_btc_m15_dominance_candle(
        klines[-1], config["btc_m15_dom_live_threshold_pct"]
    )
    if not live_metrics:
        return

    candle_age_sec = (time.time() * 1000.0 - live_metrics["open_ts"]) / 1000.0
    logger.info(
        "[BTC M15 DOM] Nến chạy (%.0fs): Mua %.1f%% | Bán %.1f%% | Delta %s USDT | Ratio %s | Side %s",
        candle_age_sec,
        live_metrics["buy_pct"],
        live_metrics["sell_pct"],
        f"{live_metrics['delta_usdt']:+,.0f}",
        ratio_str,
        live_metrics["side"],
    )
    if candle_age_sec < config["btc_m15_dom_live_min_age_sec"]:
        return

    side = live_metrics["side"]
    if side not in ("BUY", "SELL"):
        return

    with STATE_LOCK:
        last_live_ts = int(state.get("btc_m15_dom_last_live_ts", 0) or 0)
        last_live_side = str(state.get("btc_m15_dom_last_live_side", "NEUTRAL"))
        last_side = str(state.get("btc_m15_dom_last_side", "NEUTRAL"))

    if live_metrics["open_ts"] != last_live_ts or side != last_live_side:
        if last_side != "NEUTRAL" and side != last_side:
            transition_label = (
                "🔄 ĐẢO CHIỀU TỪ BÁN → MUA"
                if side == "BUY"
                else "🔄 ĐẢO CHIỀU TỪ MUA → BÁN"
            )
        else:
            transition_label = "➡️ TIẾP DIỄN"

        msg = _build_btc_m15_dom_message(
            live_metrics,
            "Cảnh báo sớm - nến đang chạy",
            transition_label,
            taker_ratio,
            config["market_type"],
        )
        sent = send_telegram_alert(
            session,
            config["telegram_token"],
            config["telegram_chat_id"],
            msg,
        )
        if sent:
            with STATE_LOCK:
                state["btc_m15_dom_last_live_ts"] = live_metrics["open_ts"]
                state["btc_m15_dom_last_live_side"] = side
                state["btc_m15_dom_last_side"] = side
            save_state(state)
            logger.info("[BTC M15 DOM] Đã gửi cảnh báo sớm (%s | %s).", side, transition_label)
        elif test_mode:
            logger.info("[BTC M15 DOM] Mẫu cảnh báo sớm:\n%s", msg)


def btc_m15_dominance_worker(state: dict[str, Any], config: dict[str, Any]) -> None:
    """Dedicated background thread checking BTC M15 buyer/seller dominance every 30s."""
    dom_session = create_http_session()
    logger.info("[BTC M15 DOM] Luồng nền đã khởi động (kiểm tra mỗi 30s).")
    while True:
        try:
            check_btc_m15_dominance_alert(dom_session, state, config, test_mode=False)
        except Exception as exc:
            logger.warning("[BTC M15 DOM] Lỗi luồng nền: %s", exc)
        time.sleep(30)


def run_scan_cycle(
    session: requests.Session,
    state: dict[str, Any],
    config: dict[str, Any],
    test_mode: bool = False,
) -> None:
    """Run one full Market Cap -> Binance match -> Volume Spike scan cycle."""
    mcap_coins = get_market_cap_coins(session, state, config)
    if not mcap_coins:
        logger.error("Không có dữ liệu coin từ CoinGecko. Bỏ qua chu kỳ này.")
        return

    large_cap_coins = {
        sym: meta
        for sym, meta in mcap_coins.items()
        if meta["market_cap"] >= config["min_market_cap_usd"]
    }
    binance_spot_pairs = fetch_binance_usdt_pairs(session, config["market_type"])
    matched_coins = match_coins_with_binance(session, large_cap_coins, config["market_type"])
    logger.info(
        "Đối chiếu sàn Binance (%s): tìm thấy %d cặp USDT có Market Cap >= $%s.",
        config["market_type"].upper(),
        len(matched_coins),
        f"{config['min_market_cap_usd']:,.0f}",
    )

    btc_benchmark = fetch_btc_benchmark(session, config)
    if btc_benchmark:
        logger.info(
            "BTC Benchmark (%s - nến vừa đóng): Giá %s | Thay đổi: %+.2f%% | Biên độ H-L: %.2f%% | Vol: %s USDT",
            config["timeframe"],
            format_price(btc_benchmark["close_price"]),
            btc_benchmark["pct_change"],
            btc_benchmark["range_pct"],
            f"{btc_benchmark['quote_vol']:,.0f}",
        )

    # Webhook on Cloudflare Worker handles /jungh; skip getUpdates to avoid 409 Conflict.
    # handle_telegram_commands(session, state, config, len(matched_coins), btc_benchmark)

    check_btc_m5_alert(session, state, config, test_mode=test_mode)
    check_btc_realtime_alert(session, state, config, test_mode=test_mode)
    check_btc_m15_dominance_alert(session, state, config, test_mode=test_mode)

    if test_mode and matched_coins:
        preview = ", ".join(
            f"{c['symbol']} ({format_market_cap(c['market_cap'])})" for c in matched_coins[:15]
        )
        logger.info("Top 15 coin lọc được: %s ...", preview)

    spikes_found = 0
    passed_all_filters: list[dict[str, Any]] = []
    sample_results: list[dict[str, Any]] = []

    for idx, coin in enumerate(matched_coins, start=1):
        symbol = coin["symbol"]
        try:
            analysis = analyze_volume_spike(session, symbol, config)
            if not analysis:
                continue

            btc_cmp = compare_with_btc(analysis, btc_benchmark)

            oi_info: dict[str, Any] | None = None
            if test_mode and idx <= 10:
                oi_info = get_open_interest_usd(session, coin, analysis["close_price"], config)
                sample_results.append(
                    {
                        **analysis,
                        "market_cap": coin["market_cap"],
                        "oi": oi_info,
                        "btc_cmp": btc_cmp,
                    }
                )

            if analysis["is_spike"]:
                spikes_found += 1
                if oi_info is None:
                    oi_info = get_open_interest_usd(session, coin, analysis["close_price"], config)

                oi_usd = oi_info["open_interest_usd"]
                if oi_usd < config["min_open_interest_usd"]:
                    logger.info(
                        "Volume Spike %s (Gấp %.2fx) nhưng OI %s < ngưỡng %s — bỏ qua. | So với BTC: %s",
                        symbol,
                        analysis["ratio"],
                        format_market_cap(oi_usd),
                        format_market_cap(config["min_open_interest_usd"]),
                        format_btc_comparison(btc_cmp),
                    )
                    continue

                passed_all_filters.append(
                    {
                        **analysis,
                        "market_cap": coin["market_cap"],
                        "oi": oi_info,
                        "btc_cmp": btc_cmp,
                    }
                )
                logger.info(
                    "ĐẠT ĐỦ 3 BỘ LỌC: %s | MCap: %s | OI: %s (%s) | Vol: %s USDT | TB20: %s USDT | Gấp %.2fx | So với BTC: %s",
                    symbol,
                    format_market_cap(coin["market_cap"]),
                    format_market_cap(oi_usd),
                    oi_info["source"],
                    f"{analysis['quote_vol']:,.0f}",
                    f"{analysis['avg_quote_vol']:,.0f}",
                    analysis["ratio"],
                    format_btc_comparison(btc_cmp),
                )

                should_send, skip_reason = should_send_telegram_alert(analysis, btc_cmp)
                if not should_send:
                    logger.info("Không gửi Telegram cho %s: %s.", symbol, skip_reason)
                    continue

                if is_in_cooldown(state, symbol, config["cooldown_minutes"]):
                    logger.info("Bỏ qua %s vì đang trong thời gian cooldown.", symbol)
                    continue

                msg = build_telegram_message(coin, analysis, oi_info, config, btc_cmp=btc_cmp)
                sent = send_telegram_alert(
                    session,
                    config["telegram_token"],
                    config["telegram_chat_id"],
                    msg,
                )
                if sent:
                    state["cooldowns"][symbol] = time.time()
                    save_state(state)
                    logger.info("Đã gửi cảnh báo Telegram cho %s.", symbol)
                elif test_mode:
                    logger.info("Nội dung cảnh báo mẫu cho %s:\n%s", symbol, msg)
        except Exception as exc:
            logger.warning("Lỗi khi kiểm tra %s: %s", symbol, exc)

        time.sleep(config["request_delay_seconds"])

    if test_mode and sample_results:
        logger.info("--- Kết quả kiểm tra mẫu (10 coin đầu: MCap + OI + Volume + So với BTC) ---")
        for item in sample_results:
            oi_val = format_market_cap(item["oi"]["open_interest_usd"])
            btc_cmp_str = format_btc_comparison(item.get("btc_cmp"))
            logger.info(
                "  %-12s | MCap: %8s | OI: %8s | Vol: %11s USDT | TB20: %11s USDT | Tỉ lệ: %5.2fx | Giá: %s (%+.2f%%) | %s",
                item["symbol"],
                format_market_cap(item["market_cap"]),
                oi_val,
                f"{item['quote_vol']:,.0f}",
                f"{item['avg_quote_vol']:,.0f}",
                item["ratio"],
                format_price(item["close_price"]),
                item["pct_change"],
                btc_cmp_str,
            )

    logger.info(
        "Hoàn tất vòng quét: %d Volume Spike, %d coin đạt đủ cả 3 bộ lọc (MCap >= %s, OI >= %s, Vol Spike).",
        spikes_found,
        len(passed_all_filters),
        format_market_cap(config["min_market_cap_usd"]),
        format_market_cap(config["min_open_interest_usd"]),
    )

    spot_pairs_for_lowcap = (
        binance_spot_pairs
        if config["market_type"] == "spot"
        else fetch_binance_usdt_pairs(session, "spot")
    )
    run_low_cap_scan_cycle(
        session,
        state,
        config,
        mcap_coins,
        spot_pairs_for_lowcap,
        test_mode=test_mode,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Crypto Volume Spike Telegram Bot")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Chạy thử 1 vòng quét rồi thoát (dùng để test bộ lọc).",
    )
    args = parser.parse_args()

    config = load_config()
    state = load_state()
    session = create_http_session()

    oi_mode = "CoinGlass V4" if config["coinglass_api_key"] else "Binance Futures Public"
    logger.info(
        "Khởi động Volume Spike Bot | Sàn: Binance %s | Khung: %s | Hệ số: >= %.1fx | Min Vol: %s USDT | Min OI: %s (%s)",
        config["market_type"].upper(),
        config["timeframe"],
        config["volume_multiplier"],
        f"{config['min_candle_volume_usdt']:,.0f}",
        format_market_cap(config["min_open_interest_usd"]),
        oi_mode,
    )

    if args.once:
        run_scan_cycle(session, state, config, test_mode=True)
        return

    btc_start_price = fetch_btc_realtime_price(session, config["market_type"])
    if btc_start_price is not None:
        with STATE_LOCK:
            if float(state.get("btc_ref_price", 0.0) or 0.0) <= 0:
                state["btc_ref_price"] = btc_start_price
                state["btc_ref_ts"] = time.time()
        save_state(state)
        startup_msg = (
            f"✅ <b>Bot đang canh BTC tức thời:</b> mốc {format_price(btc_start_price)} | "
            f"ngưỡng ±${config['btc_move_threshold_usd']:g} hoặc ±{config['btc_move_threshold_pct']:g}% "
            f"(mỗi {config['btc_poll_seconds']}s)"
        )
        if send_telegram_alert(session, config["telegram_token"], config["telegram_chat_id"], startup_msg):
            logger.info("Đã gửi tin nhắn xác nhận khởi động về Telegram.")

    btc_thread = threading.Thread(target=btc_realtime_worker, args=(state, config), daemon=True)
    btc_thread.start()

    btc_dom_thread = threading.Thread(target=btc_m15_dominance_worker, args=(state, config), daemon=True)
    btc_dom_thread.start()

    while True:
        start_ts = time.time()
        try:
            run_scan_cycle(session, state, config, test_mode=False)
        except Exception as exc:
            logger.exception("Lỗi không mong muốn trong vòng quét: %s", exc)

        elapsed = time.time() - start_ts
        sleep_time = max(10.0, config["check_interval_seconds"] - elapsed)
        logger.info("Chờ %.0f giây trước lần quét tiếp theo...", sleep_time)
        time.sleep(sleep_time)


if __name__ == "__main__":
    main()
