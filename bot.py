import argparse
import html
import json
import logging
import os
import sys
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

COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"
COINGLASS_OI_EXCHANGE_LIST_URL = (
    "https://open-api-v4.coinglass.com/api/futures/openInterest/exchange-list"
)
BINANCE_SPOT_BASE = "https://data-api.binance.vision"
BINANCE_SPOT_FALLBACK = "https://api.binance.com"
BINANCE_FUTURES_BASE = "https://fapi.binance.com"
OKX_OI_URL = "https://www.okx.com/api/v5/public/open-interest"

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
    }


def load_state() -> dict[str, Any]:
    """Load persisted cooldowns and cached market cap data from state.json."""
    default_state: dict[str, Any] = {
        "cooldowns": {},
        "market_cap_cache": {"updated_at": 0, "coins": {}},
    }
    if not STATE_FILE.exists():
        return default_state
    try:
        with STATE_FILE.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_state
        data.setdefault("cooldowns", {})
        data.setdefault("market_cap_cache", {"updated_at": 0, "coins": {}})
        return data
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("Không đọc được state.json (%s), dùng state mặc định.", exc)
        return default_state


def save_state(state: dict[str, Any]) -> None:
    """Persist state.json atomically to avoid corruption."""
    tmp_file = STATE_FILE.with_suffix(".tmp")
    try:
        with tmp_file.open("w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, ensure_ascii=False)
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
    refresh_seconds = config["market_cap_refresh_hours"] * 3600

    if not force_refresh and cached_coins and (time.time() - updated_at) < refresh_seconds:
        age_hours = (time.time() - updated_at) / 3600
        logger.info(
            "Dùng cache Market Cap (%d coin, cập nhật %.1f giờ trước).",
            len(cached_coins),
            age_hours,
        )
        return cached_coins

    try:
        fresh_coins = fetch_coingecko_market_caps(session, config["min_market_cap_usd"])
        if fresh_coins:
            state["market_cap_cache"] = {
                "updated_at": time.time(),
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
        f"🚨 <b>CẢNH BÁO KÍCH VOLUME: #{symbol}</b>\n\n"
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
        logger.error("Gửi tin nhắn Telegram thất bại: %s", exc)
        return False


def is_in_cooldown(state: dict[str, Any], symbol: str, cooldown_minutes: float) -> bool:
    """Check whether symbol is still within anti-spam cooldown window."""
    last_sent = float(state.get("cooldowns", {}).get(symbol, 0))
    return (time.time() - last_sent) < (cooldown_minutes * 60)


def should_send_telegram_alert(
    analysis: dict[str, Any],
    btc_cmp: dict[str, Any] | None,
) -> tuple[bool, str]:
    """Verify positive price change and stronger-than-BTC momentum before alerting."""
    coin_pct = float(analysis["pct_change"])
    if coin_pct <= 0:
        return False, f"% thay đổi giá ({coin_pct:+.2f}%) <= 0"
    if not btc_cmp:
        return False, "không có dữ liệu BTC benchmark để so sánh"

    btc_pct = float(btc_cmp["btc_pct"])
    if not (abs(coin_pct) > abs(btc_pct) and coin_pct > btc_pct):
        return (
            False,
            f"không biến động mạnh hơn và tăng vượt BTC (Coin {coin_pct:+.2f}% vs BTC {btc_pct:+.2f}%)",
        )
    return True, ""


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

    matched_coins = match_coins_with_binance(session, mcap_coins, config["market_type"])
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
