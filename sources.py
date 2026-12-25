
import os
import time
from datetime import datetime, timezone, timedelta
from typing import Optional

import httpx
import psycopg

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field


router = APIRouter(prefix="/sources", tags=["Fontes de dados"])

# ============================================================
# CONFIGURAÇÕES
# ============================================================

market_cache = {}

CACHE_DURATION = 60
COINGECKO_COOLDOWN = 300

MAX_DATA_AGE_MINUTES = 30
MAX_COMPARISON_TIME_DIFFERENCE_MINUTES = 5
MAX_DIVERGENCE_PERCENT = 2.0

ASSETS = ["BTC", "ETH", "SOL"]

BRL_SOURCES = [
    "CoinGecko",
    "CoinMarketCap",
    "Binance",
    "Foxbit",
    "Brasil Bitcoin"
]

USD_SOURCES = [
    "Kraken",
    "Coinbase",
    "Gemini"
]

SOURCE_MAX_AGE_MINUTES = {
    "CoinGecko": 30,
    "CoinMarketCap": 30,
    "Binance": 30,
    "Foxbit": 30,
    "Brasil Bitcoin": 1440,
    "Kraken": 30,
    "Coinbase": 30,
    "Gemini": 30
}

COMPLEMENTARY_SOURCES = ["Brasil Bitcoin"]

BRASILBITCOIN_URL = (
    "https://brasilbitcoin.com.br/api/v2/ticker24h"
)

FOXBIT_URL = (
    "https://api.foxbit.com.br/rest/v3/markets/ticker/24hr"
)

KRAKEN_URL = "https://api.kraken.com/0/public/Ticker"

COINBASE_URL = "https://api.exchange.coinbase.com"

GEMINI_URL = "https://api.gemini.com/v1/pubticker"


# ============================================================
# MODELOS
# ============================================================

class Source(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    category: str
    api_url: str
    description: Optional[str] = None


# ============================================================
# BANCO DE DADOS
# ============================================================

def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise Exception("DATABASE_URL não configurada.")

    return psycopg.connect(database_url)


def create_table():
    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                CREATE TABLE IF NOT EXISTS sources (
                    id BIGSERIAL PRIMARY KEY,
                    name VARCHAR(100) NOT NULL,
                    category VARCHAR(100) NOT NULL,
                    api_url TEXT NOT NULL,
                    description TEXT,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS market_history (
                    id BIGSERIAL PRIMARY KEY,
                    symbol VARCHAR(20) NOT NULL,
                    price NUMERIC(30,12) NOT NULL,
                    currency VARCHAR(10) NOT NULL,
                    source VARCHAR(100) NOT NULL,
                    source_updated_at TIMESTAMPTZ,
                    collected_at TIMESTAMPTZ NOT NULL
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS
                idx_market_history_symbol_date
                ON market_history (symbol, collected_at DESC)
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS
                idx_market_history_currency
                ON market_history (currency, symbol, collected_at DESC)
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS source_fetch_state (
                    source VARCHAR(100) PRIMARY KEY,
                    last_attempt_at TIMESTAMPTZ,
                    cooldown_until TIMESTAMPTZ
                )
            """)

        conn.commit()


def parse_market_timestamp(value):

    if isinstance(value, datetime):

        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)

        return value.astimezone(timezone.utc)

    if isinstance(value, (int, float)):

        try:
            timestamp = float(value)

            if timestamp > 100000000000:
                timestamp /= 1000

            return datetime.fromtimestamp(
                timestamp,
                timezone.utc
            )

        except (ValueError, OSError, OverflowError):
            return None

    if isinstance(value, str):

        try:
            parsed = datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)

            return parsed.astimezone(timezone.utc)

        except ValueError:
            return None

    return None


def get_source_max_age(source):
    return SOURCE_MAX_AGE_MINUTES.get(
        source,
        MAX_DATA_AGE_MINUTES
    )


def save_market_history(prices):

    create_table()

    collected_at = datetime.now(timezone.utc)

    with get_connection() as conn:
        with conn.cursor() as cur:

            for item in prices:

                updated_at = parse_market_timestamp(
                    item.get("last_updated")
                )

                cur.execute("""
                    INSERT INTO market_history (
                        symbol,
                        price,
                        currency,
                        source,
                        source_updated_at,
                        collected_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    item["symbol"],
                    item["price"],
                    item.get("currency", "BRL"),
                    item["source"],
                    updated_at,
                    collected_at
                ))

        conn.commit()


def get_latest_prices(source=None, currency=None):

    create_table()

    conditions = []
    params = []

    if source:
        conditions.append("source = %s")
        params.append(source)

    if currency:
        conditions.append("currency = %s")
        params.append(currency)

    where = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    query = f"""
        SELECT DISTINCT ON (symbol, currency)
            symbol,
            price,
            currency,
            source,
            source_updated_at,
            collected_at
        FROM market_history
        {where}
        ORDER BY symbol, currency, collected_at DESC
    """

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

    return [
        {
            "symbol": row[0],
            "price": row[1],
            "currency": row[2],
            "source": row[3],
            "last_updated": row[4],
            "collected_at": row[5]
        }
        for row in rows
    ]


def get_source_cooldown(source):

    create_table()

    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT cooldown_until
                FROM source_fetch_state
                WHERE source = %s
            """, (source,))

            row = cur.fetchone()

    return bool(
        row
        and row[0]
        and row[0] > datetime.now(timezone.utc)
    )


def set_source_cooldown(source, seconds):

    now = datetime.now(timezone.utc)
    cooldown_until = now + timedelta(seconds=seconds)

    create_table()

    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO source_fetch_state (
                    source,
                    last_attempt_at,
                    cooldown_until
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (source)
                DO UPDATE SET
                    last_attempt_at = EXCLUDED.last_attempt_at,
                    cooldown_until = EXCLUDED.cooldown_until
            """, (source, now, cooldown_until))

        conn.commit()


def clear_source_cooldown(source):

    create_table()

    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO source_fetch_state (
                    source,
                    last_attempt_at,
                    cooldown_until
                )
                VALUES (%s, %s, NULL)
                ON CONFLICT (source)
                DO UPDATE SET
                    last_attempt_at = EXCLUDED.last_attempt_at,
                    cooldown_until = NULL
            """, (
                source,
                datetime.now(timezone.utc)
            ))

        conn.commit()


def get_database_fallback(currency=None):

    records = get_latest_prices(currency=currency)

    results = []
    now = datetime.now(timezone.utc)

    for item in records:

        collected_at = item["collected_at"]
        age = None

        if collected_at:

            if collected_at.tzinfo is None:
                collected_at = collected_at.replace(
                    tzinfo=timezone.utc
                )

            age = round(
                (now - collected_at).total_seconds() / 60,
                2
            )

        results.append({
            **item,
            "cached": True,
            "data_age_minutes": age,
            "is_stale": (
                age is None
                or age > MAX_DATA_AGE_MINUTES
            )
        })

    return results


# ============================================================
# FUNÇÕES AUXILIARES
# ============================================================

def http_get(url, params=None, headers=None, timeout=20):

    response = httpx.get(
        url,
        params=params,
        headers=headers,
        timeout=timeout
    )

    response.raise_for_status()

    return response


def cached_result(cache_key):

    cached = market_cache.get(cache_key)

    if cached and time.time() - cached["time"] < CACHE_DURATION:
        return {
            **cached["data"],
            "cached": True
        }

    return None


def save_cached_result(cache_key, output):

    market_cache[cache_key] = {
        "time": time.time(),
        "data": output
    }

    return output


def make_price(
    symbol,
    price,
    currency,
    source,
    timestamp,
    **extra
):

    return {
        "symbol": symbol,
        "price": float(price),
        "currency": currency,
        "source": source,
        "last_updated": parse_market_timestamp(timestamp),
        **extra
    }


# ============================================================
# COINMARKETCAP - BRL
# ============================================================

def collect_coinmarketcap():

    cached = cached_result("coinmarketcap")

    if cached:
        return cached

    api_key = os.getenv("COINMARKETCAP_API_KEY")

    if not api_key:
        raise HTTPException(
            status_code=500,
            detail="Chave da CoinMarketCap não configurada."
        )

    url = (
        "https://pro-api.coinmarketcap.com/v1/"
        "cryptocurrency/quotes/latest"
    )

    try:

        response = http_get(
            url,
            headers={"X-CMC_PRO_API_KEY": api_key},
            params={
                "symbol": ",".join(ASSETS),
                "convert": "BRL"
            }
        )

        data = response.json().get("data", {})
        prices = []

        for symbol in ASSETS:

            coin = data.get(symbol)

            if not coin:
                continue

            quote = coin.get("quote", {}).get("BRL", {})

            price = quote.get("price")
            updated_at = quote.get("last_updated")

            if price is None or float(price) <= 0 or not updated_at:
                continue

            prices.append(make_price(
                symbol,
                price,
                "BRL",
                "CoinMarketCap",
                updated_at
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Nenhum preço válido recebido da CoinMarketCap."
            )

        save_market_history(prices)

        return save_cached_result("coinmarketcap", {
            "source": "CoinMarketCap",
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False
        })

    except HTTPException:
        raise

    except httpx.HTTPStatusError as e:

        status = e.response.status_code

        if status in (401, 403):
            detail = "A CoinMarketCap recusou a chave de API."
        elif status == 429:
            detail = "Limite de consultas da CoinMarketCap atingido."
        else:
            detail = f"Erro HTTP da CoinMarketCap: {status}"

        raise HTTPException(status_code=status, detail=detail)

    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e))


# ============================================================
# BRASIL BITCOIN - BRL
# ============================================================

def collect_brasilbitcoin():

    source_name = "Brasil Bitcoin"

    cached = cached_result("brasilbitcoin")

    if cached:
        return cached

    try:

        response = http_get(
            BRASILBITCOIN_URL,
            headers={
                "Accept": "application/json",
                "User-Agent": "Zuleide-Crypto-Monitor/1.0"
            }
        )

        payload = response.json()

        if isinstance(payload, dict):

            if payload.get("success") is False:
                raise HTTPException(
                    status_code=502,
                    detail="Brasil Bitcoin retornou success=false."
                )

            data = payload.get("data", [])

        elif isinstance(payload, list):
            data = payload

        else:
            raise HTTPException(
                status_code=502,
                detail="Formato inesperado da Brasil Bitcoin."
            )

        if isinstance(data, dict):
            data = [data]

        if not isinstance(data, list):
            raise HTTPException(
                status_code=502,
                detail="Lista de mercados da Brasil Bitcoin inválida."
            )

        prices = []

        for item in data:

            if not isinstance(item, dict):
                continue

            pair = str(item.get("pair", "")).upper()

            if not pair.endswith("BRL"):
                continue

            symbol = pair[:-3]

            if symbol not in ASSETS:
                continue

            try:
                price = float(item.get("lastPrice"))
            except (TypeError, ValueError):
                continue

            if price <= 0:
                continue

            close_time = parse_market_timestamp(
                item.get("closeTime")
            )

            open_time = parse_market_timestamp(
                item.get("openTime")
            )

            prices.append(make_price(
                symbol,
                price,
                "BRL",
                source_name,
                close_time,
                market_open_time=open_time,
                market_close_time=close_time,
                volume=item.get("volume"),
                brl_volume=item.get("brlVolume"),
                trade_count=item.get("count"),
                timestamp_type="market_interval_close"
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Brasil Bitcoin não retornou pares BRL válidos."
            )

        save_market_history(prices)

        return save_cached_result("brasilbitcoin", {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": BRASILBITCOIN_URL
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Brasil Bitcoin: {str(e)}"
        )


# ============================================================
# FOXBIT - BRL
# ============================================================

def collect_foxbit():

    source_name = "Foxbit"

    cached = cached_result("foxbit")

    if cached:
        return cached

    market_mapping = {
        "btcbrl": "BTC",
        "ethbrl": "ETH",
        "solbrl": "SOL"
    }

    try:

        response = http_get(
            FOXBIT_URL,
            headers={
                "Accept": "application/json",
                "User-Agent": "Zuleide-Crypto-Monitor/1.0"
            }
        )

        payload = response.json()

        if isinstance(payload, dict):
            data = payload.get("data", payload.get("result", []))
        else:
            data = payload

        if isinstance(data, dict):
            data = [data]

        if not isinstance(data, list):
            raise HTTPException(
                status_code=502,
                detail="Formato inesperado da Foxbit."
            )

        prices = []

        for item in data:

            if not isinstance(item, dict):
                continue

            market = str(
                item.get("market_symbol", item.get("market", ""))
            ).lower()

            symbol = market_mapping.get(market)

            if symbol not in ASSETS:
                continue

            last_trade = item.get("last_trade", {})

            if not isinstance(last_trade, dict):
                continue

            try:
                price = float(last_trade.get("price"))
            except (TypeError, ValueError):
                continue

            trade_date = last_trade.get("date")

            if price <= 0 or not trade_date:
                continue

            updated_at = parse_market_timestamp(trade_date)

            if updated_at is None:
                continue

            rolling = item.get("rolling_24h", {})

            if not isinstance(rolling, dict):
                rolling = {}

            prices.append(make_price(
                symbol,
                price,
                "BRL",
                source_name,
                updated_at,
                timestamp_type="last_trade",
                market=market,
                trade_count=rolling.get("trades_count"),
                bid=item.get("best_bid"),
                ask=item.get("best_ask")
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Foxbit não retornou negociações válidas."
            )

        save_market_history(prices)

        return save_cached_result("foxbit", {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": FOXBIT_URL
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Foxbit: {str(e)}"
        )


# ============================================================
# COINGECKO - BRL
# ============================================================

def collect_coingecko():

    source_name = "CoinGecko"

    try:

        if get_source_cooldown(source_name):
            return {
                "source": source_name,
                "status": "cooldown",
                "message": "Consultas temporariamente suspensas.",
                "fallback": get_database_fallback("BRL")
            }

        url = (
            "https://api.coingecko.com/api/v3/simple/price"
            "?ids=bitcoin,ethereum,solana"
            "&vs_currencies=brl"
            "&include_last_updated_at=true"
        )

        response = http_get(url)

        data = response.json()

        names = {
            "bitcoin": "BTC",
            "ethereum": "ETH",
            "solana": "SOL"
        }

        prices = []

        for coin, symbol in names.items():

            coin_data = data.get(coin, {})
            price = coin_data.get("brl")

            if price is None or float(price) <= 0:
                continue

            timestamp = coin_data.get("last_updated_at")

            updated_at = (
                datetime.fromtimestamp(timestamp, timezone.utc)
                if timestamp else None
            )

            prices.append(make_price(
                symbol,
                price,
                "BRL",
                source_name,
                updated_at
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="CoinGecko não retornou preços válidos."
            )

        save_market_history(prices)
        clear_source_cooldown(source_name)

        return {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False
        }

    except httpx.HTTPStatusError as e:

        if e.response.status_code == 429:

            set_source_cooldown(
                source_name,
                COINGECKO_COOLDOWN
            )

            return {
                "source": source_name,
                "status": "rate_limited",
                "message": "CoinGecko limitou temporariamente as consultas.",
                "fallback": get_database_fallback("BRL")
            }

        raise HTTPException(
            status_code=502,
            detail=f"Erro HTTP CoinGecko: {e.response.status_code}"
        )

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e))


# ============================================================
# BINANCE - BRL
# ============================================================

def collect_binance():

    cached = cached_result("binance")

    if cached:
        return cached

    url = "https://data-api.binance.vision/api/v3/ticker/24hr"

    try:

        response = http_get(
            url,
            params={
                "symbols": '["BTCBRL","ETHBRL","SOLBRL"]'
            }
        )

        data = response.json()

        if isinstance(data, dict):
            data = [data]

        prices = []

        for item in data:

            pair = item.get("symbol")

            symbol = (
                pair.replace("BRL", "")
                if pair else None
            )

            if symbol not in ASSETS:
                continue

            try:
                price = float(item.get("lastPrice"))
            except (TypeError, ValueError):
                continue

            close_time = item.get("closeTime")

            if price <= 0 or not close_time:
                continue

            prices.append(make_price(
                symbol,
                price,
                "BRL",
                "Binance",
                close_time
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Binance não retornou pares BRL válidos."
            )

        save_market_history(prices)

        return save_cached_result("binance", {
            "source": "Binance",
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Binance: {str(e)}"
        )


# ============================================================
# KRAKEN - USD
# ============================================================

def collect_kraken():

    source_name = "Kraken"

    cached = cached_result("kraken")

    if cached:
        return cached

    pairs = ["XBTUSD", "ETHUSD", "SOLUSD"]

    symbol_mapping = {
        "XXBTZUSD": "BTC",
        "XBTUSD": "BTC",
        "BTCUSD": "BTC",
        "XETHZUSD": "ETH",
        "ETHUSD": "ETH",
        "SOLUSD": "SOL"
    }

    try:

        response = http_get(
            KRAKEN_URL,
            params={"pair": ",".join(pairs)}
        )

        payload = response.json()

        errors = payload.get("error", [])

        if errors:
            raise HTTPException(
                status_code=502,
                detail=f"Kraken retornou erro: {errors}"
            )

        data = payload.get("result", {})

        prices = []

        for pair_key, item in data.items():

            normalized_key = pair_key.upper().replace("/", "")

            symbol = symbol_mapping.get(normalized_key)

            if not symbol:
                continue

            close_data = item.get("c", [])

            if not close_data:
                continue

            try:
                price = float(close_data[0])
            except (TypeError, ValueError):
                continue

            if price <= 0:
                continue

            collection_time = datetime.now(timezone.utc)

            prices.append(make_price(
                symbol,
                price,
                "USD",
                source_name,
                collection_time,
                timestamp_type="collection_fallback",
                timestamp_note=(
                    "Kraken Ticker não disponibiliza timestamp "
                    "individual da última negociação."
                ),
                market=pair_key,
                volume_24h=(
                    item.get("v", [None, None])[1]
                    if item.get("v") else None
                )
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Kraken não retornou preços USD válidos."
            )

        save_market_history(prices)

        return save_cached_result("kraken", {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": KRAKEN_URL
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Kraken: {str(e)}"
        )


# ============================================================
# COINBASE - USD
# ============================================================

def collect_coinbase():

    source_name = "Coinbase"

    cached = cached_result("coinbase")

    if cached:
        return cached

    products = {
        "BTC-USD": "BTC",
        "ETH-USD": "ETH",
        "SOL-USD": "SOL"
    }

    prices = []

    try:

        for product_id, symbol in products.items():

            url = f"{COINBASE_URL}/products/{product_id}/ticker"

            response = http_get(
                url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "Zuleide-Crypto-Monitor/1.0"
                }
            )

            data = response.json()

            try:
                price = float(data.get("price"))
            except (TypeError, ValueError):
                continue

            if price <= 0:
                continue

            timestamp = parse_market_timestamp(
                data.get("time")
            )

            timestamp_type = "exchange_timestamp"

            if timestamp is None:
                timestamp = datetime.now(timezone.utc)
                timestamp_type = "collection_fallback"

            prices.append(make_price(
                symbol,
                price,
                "USD",
                source_name,
                timestamp,
                timestamp_type=timestamp_type,
                product_id=product_id,
                trade_id=data.get("trade_id"),
                size=data.get("size")
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Coinbase não retornou preços USD válidos."
            )

        save_market_history(prices)

        return save_cached_result("coinbase", {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": COINBASE_URL
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Coinbase: {str(e)}"
        )


# ============================================================
# GEMINI - USD
# ============================================================

def collect_gemini():

    source_name = "Gemini"

    cached = cached_result("gemini")

    if cached:
        return cached

    products = {
        "btcusd": "BTC",
        "ethusd": "ETH",
        "solusd": "SOL"
    }

    prices = []

    try:

        for product_id, symbol in products.items():

            url = f"{GEMINI_URL}/{product_id}"

            response = http_get(
                url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "Zuleide-Crypto-Monitor/1.0"
                }
            )

            data = response.json()

            if not isinstance(data, dict):
                continue

            try:
                price = float(data.get("last"))
            except (TypeError, ValueError):
                continue

            if price <= 0:
                continue

            volume = data.get("volume", {})

            if not isinstance(volume, dict):
                volume = {}

            timestamp = parse_market_timestamp(
                volume.get("timestamp")
            )

            if timestamp is None:

                timestamp = datetime.now(timezone.utc)

                timestamp_type = "collection_fallback"

                timestamp_note = (
                    "Timestamp do ticker indisponível. "
                    "Foi utilizado o horário da coleta."
                )

            else:

                timestamp_type = "ticker_volume_timestamp"

                timestamp_note = (
                    "Timestamp associado ao volume de 24 horas "
                    "da Gemini, não ao horário individual "
                    "da última negociação."
                )

            prices.append(make_price(
                symbol,
                price,
                "USD",
                source_name,
                timestamp,
                timestamp_type=timestamp_type,
                timestamp_note=timestamp_note,
                product_id=product_id.upper(),
                bid=data.get("bid"),
                ask=data.get("ask"),
                base_volume=volume.get(symbol),
                quote_volume=volume.get("USD")
            ))

        if not prices:
            raise HTTPException(
                status_code=502,
                detail="Gemini não retornou preços USD válidos."
            )

        save_market_history(prices)

        return save_cached_result("gemini", {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": GEMINI_URL
        })

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Gemini: {str(e)}"
        )


# ============================================================
# TESTE DE CONEXÃO
# ============================================================

@router.get("/test-connection")
def test_connection():

    try:

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                result = cur.fetchone()

        return {
            "database": "connected",
            "test": result[0]
        }

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# LISTAR FONTES
# ============================================================

@router.get("/")
def list_sources():

    try:

        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT
                        id,
                        name,
                        category,
                        api_url,
                        description,
                        created_at
                    FROM sources
                    ORDER BY id
                """)

                rows = cur.fetchall()

        return [
            {
                "id": row[0],
                "name": row[1],
                "category": row[2],
                "api_url": row[3],
                "description": row[4],
                "created_at": row[5]
            }
            for row in rows
        ]

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# CADASTRAR FONTE
# ============================================================

@router.post("/")
def add_source(source: Source):

    try:

        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT id
                    FROM sources
                    WHERE LOWER(name) = LOWER(%s)
                       OR LOWER(api_url) = LOWER(%s)
                """, (
                    source.name,
                    source.api_url
                ))

                if cur.fetchone():
                    raise HTTPException(
                        status_code=409,
                        detail="Esta fonte já está cadastrada."
                    )

                cur.execute("""
                    INSERT INTO sources (
                        name,
                        category,
                        api_url,
                        description
                    )
                    VALUES (%s, %s, %s, %s)
                    RETURNING id
                """, (
                    source.name,
                    source.category,
                    source.api_url,
                    source.description
                ))

                source_id = cur.fetchone()[0]

            conn.commit()

        return {
            "status": "success",
            "message": "Fonte cadastrada.",
            "id": source_id
        }

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# ROTAS BRASILEIRAS INDIVIDUAIS
# ============================================================

@router.get("/coingecko")
def coingecko_route():
    return collect_coingecko()


@router.get("/coinmarketcap")
def coinmarketcap_route():
    return collect_coinmarketcap()


@router.get("/binance")
def binance_route():
    return collect_binance()


@router.get("/brasilbitcoin")
def brasilbitcoin_route():
    return collect_brasilbitcoin()


@router.get("/foxbit")
def foxbit_route():
    return collect_foxbit()


# ============================================================
# ROTAS INTERNACIONAIS INDIVIDUAIS
# ============================================================

@router.get("/kraken")
def kraken_route():
    return collect_kraken()


@router.get("/coinbase")
def coinbase_route():
    return collect_coinbase()


@router.get("/gemini")
def gemini_route():
    return collect_gemini()


# ============================================================
# HISTÓRICO
# ============================================================

@router.get("/history")
def get_market_history(
    symbol: Optional[str] = None,
    currency: Optional[str] = None,
    limit: int = Query(default=100, ge=1, le=500)
):

    try:

        create_table()

        conditions = []
        params = []

        if symbol:
            conditions.append("UPPER(symbol) = UPPER(%s)")
            params.append(symbol)

        if currency:
            conditions.append("UPPER(currency) = UPPER(%s)")
            params.append(currency)

        where = (
            "WHERE " + " AND ".join(conditions)
            if conditions else ""
        )

        query = f"""
            SELECT
                id,
                symbol,
                price,
                currency,
                source,
                source_updated_at,
                collected_at
            FROM market_history
            {where}
            ORDER BY collected_at DESC
            LIMIT %s
        """

        params.append(limit)

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()

        history = [
            {
                "id": row[0],
                "symbol": row[1],
                "price": row[2],
                "currency": row[3],
                "source": row[4],
                "source_updated_at": row[5],
                "collected_at": row[6]
            }
            for row in rows
        ]

        return {
            "total": len(history),
            "history": history
        }

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# VALIDAÇÃO DOS DADOS
# ============================================================

def validate_market_record(record):

    now = datetime.now(timezone.utc)

    (
        symbol,
        price,
        currency,
        source,
        updated_at,
        collected_at
    ) = record

    reasons = []

    source_max_age = get_source_max_age(source)

    if price is None or price <= 0:
        reasons.append("Preço inválido ou menor que zero.")

    if not source:
        reasons.append("Origem dos dados não identificada.")

    if not currency:
        reasons.append("Moeda de referência não identificada.")

    if collected_at is None:
        reasons.append("Data de coleta ausente.")

    else:

        if collected_at.tzinfo is None:
            collected_at = collected_at.replace(tzinfo=timezone.utc)

        if collected_at > now + timedelta(minutes=5):
            reasons.append("Data de coleta está no futuro.")

        elif now - collected_at > timedelta(minutes=MAX_DATA_AGE_MINUTES):
            reasons.append("Registro coletado há mais de 30 minutos.")

    if updated_at is None:
        reasons.append("Data de atualização da fonte ausente.")

    else:

        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(tzinfo=timezone.utc)

        if updated_at > now + timedelta(minutes=5):
            reasons.append("Atualização da fonte está no futuro.")

        elif now - updated_at > timedelta(minutes=source_max_age):
            reasons.append(
                f"Dados da fonte desatualizados. Limite: {source_max_age} minutos."
            )

    return {
        "symbol": symbol,
        "price": price,
        "currency": currency,
        "source": source,
        "source_updated_at": updated_at,
        "collected_at": collected_at,
        "source_max_age_minutes": source_max_age,
        "status": "attention" if reasons else "valid_single_source",
        "checks": {
            "positive_price": price is not None and price > 0,
            "identified_source": bool(source),
            "identified_currency": bool(currency),
            "collection_date_present": collected_at is not None,
            "source_date_present": updated_at is not None,
            "cross_source_consistency": "not_checked"
        },
        "reasons": reasons
    }


@router.get("/validation")
def validate_market_data(currency: Optional[str] = None):

    try:

        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:

                if currency:

                    cur.execute("""
                        SELECT DISTINCT ON (symbol, currency)
                            symbol,
                            price,
                            currency,
                            source,
                            source_updated_at,
                            collected_at
                        FROM market_history
                        WHERE UPPER(currency) = UPPER(%s)
                        ORDER BY symbol, currency, collected_at DESC
                    """, (currency,))

                else:

                    cur.execute("""
                        SELECT DISTINCT ON (symbol, currency)
                            symbol,
                            price,
                            currency,
                            source,
                            source_updated_at,
                            collected_at
                        FROM market_history
                        ORDER BY symbol, currency, collected_at DESC
                    """)

                rows = cur.fetchall()

        results = [
            validate_market_record(row)
            for row in rows
        ]

        valid_count = sum(
            1 for item in results
            if item["status"] == "valid_single_source"
        )

        attention_count = sum(
            1 for item in results
            if item["status"] == "attention"
        )

        return {
            "system": "Zuleide",
            "validation": "completed",
            "currency_filter": currency,
            "total_assets": len(results),
            "valid": valid_count,
            "attention": attention_count,
            "cross_source_comparison": "not_checked",
            "results": results
        }

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# COMPARADOR UNIVERSAL
# ============================================================

def get_price_age(timestamp, now):

    if not timestamp:
        return None

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return (now - timestamp).total_seconds() / 60


def compare_market_group(currency, collectors, complementary_sources=None):

    now = datetime.now(timezone.utc)

    complementary_sources = complementary_sources or []

    source_data = {}
    source_status = {}

    for name, collector in collectors:

        try:

            result = collector()

            if result.get("status") == "success":

                source_data[name] = {
                    item["symbol"]: item
                    for item in result.get("prices", [])
                    if item.get("currency") == currency
                }

                source_status[name] = "available"

            else:

                source_status[name] = result.get(
                    "status",
                    "unavailable"
                )

        except Exception as e:

            source_status[name] = "error"
            source_status[name + "_error"] = str(e)

    results = []

    for symbol in ASSETS:

        valid_prices = []
        rejected_sources = []

        for source_name, data in source_data.items():

            item = data.get(symbol)

            if not item:
                continue

            try:
                price = float(item["price"])
            except (TypeError, ValueError):
                price = 0

            timestamp = parse_market_timestamp(
                item.get("last_updated")
            )

            if price <= 0 or timestamp is None:

                rejected_sources.append({
                    "source": source_name,
                    "reason": "Preço ou horário inválido."
                })

                continue

            age = get_price_age(timestamp, now)

            source_max_age = get_source_max_age(source_name)

            if age < -5 or age > source_max_age:

                rejected_sources.append({
                    "source": source_name,
                    "reason": "Cotação fora do limite de atualização.",
                    "data_age_minutes": round(age, 2),
                    "maximum_age_minutes": source_max_age
                })

                continue

            valid_prices.append({
                "source": source_name,
                "price": price,
                "timestamp": timestamp,
                "age_minutes": round(age, 2),
                "maximum_age_minutes": source_max_age,
                "complementary": source_name in complementary_sources
            })

        if not valid_prices:

            results.append({
                "symbol": symbol,
                "currency": currency,
                "status": "unavailable",
                "message": "Nenhuma fonte forneceu cotação válida.",
                "rejected_sources": rejected_sources
            })

            continue

        if len(valid_prices) == 1:

            item = valid_prices[0]

            results.append({
                "symbol": symbol,
                "currency": currency,
                "status": "single_source",
                "available_source": item["source"],
                "price": item["price"],
                "source_updated_at": item["timestamp"],
                "data_age_minutes": item["age_minutes"],
                "complementary_source": item["complementary"],
                "rejected_sources": rejected_sources
            })

            continue

        reference_prices = [
            item for item in valid_prices
            if not item["complementary"]
        ]

        time_difference = None

        if len(reference_prices) >= 2:

            timestamps = [
                item["timestamp"]
                for item in reference_prices
            ]

            time_difference = (
                max(timestamps) - min(timestamps)
            ).total_seconds() / 60

            if time_difference > MAX_COMPARISON_TIME_DIFFERENCE_MINUTES:

                results.append({
                    "symbol": symbol,
                    "currency": currency,
                    "status": "different_update_times",
                    "available_sources": [
                        item["source"] for item in valid_prices
                    ],
                    "reference_sources": [
                        item["source"] for item in reference_prices
                    ],
                    "time_difference_minutes": round(time_difference, 2),
                    "message": (
                        "As fontes principais não possuem horários "
                        "compatíveis para comparação."
                    ),
                    "rejected_sources": rejected_sources
                })

                continue

        prices = [
            item["price"] for item in valid_prices
        ]

        average = sum(prices) / len(prices)
        lowest = min(prices)
        highest = max(prices)

        divergence = (
            (highest - lowest) / average
        ) * 100

        results.append({
            "symbol": symbol,
            "currency": currency,
            "status": "compared",
            "source_count": len(valid_prices),

            "prices": {
                item["source"]: item["price"]
                for item in valid_prices
            },

            "source_ages_minutes": {
                item["source"]: item["age_minutes"]
                for item in valid_prices
            },

            "complementary_sources": [
                item["source"]
                for item in valid_prices
                if item["complementary"]
            ],

            "reference_average": round(average, 8),
            "lowest_price": lowest,
            "highest_price": highest,

            "divergence_percent": round(divergence, 4),

            "divergence_alert": (
                divergence > MAX_DIVERGENCE_PERCENT
            ),

            "time_difference_minutes": (
                round(time_difference, 2)
                if time_difference is not None
                else None
            ),

            "time_sync_applied_to": [
                item["source"]
                for item in reference_prices
            ],

            "rejected_sources": rejected_sources
        })

    compared = [
        item for item in results
        if item["status"] == "compared"
    ]

    single_source = [
        item for item in results
        if item["status"] == "single_source"
    ]

    if compared:
        overall_status = "completed"
    elif single_source:
        overall_status = "partial"
    else:
        overall_status = "unavailable"

    return {
        "system": "Zuleide",
        "module": "Price Comparison",
        "market": currency,
        "currency": currency,
        "status": overall_status,

        "comparison_available": len(compared) > 0,

        "sources": source_status,

        "total_sources": len(collectors),
        "total_assets": len(results),
        "compared_assets": len(compared),
        "single_source_assets": len(single_source),

        "divergence_threshold_percent": MAX_DIVERGENCE_PERCENT,

        "source_max_age_minutes": {
            name: SOURCE_MAX_AGE_MINUTES[name]
            for name, _ in collectors
        },

        "complementary_sources": complementary_sources,

        "results": results,

        "notice": (
            f"Comparação exclusiva em {currency}. "
            "Nenhum preço de outra moeda é incluído nesta média. "
            "As fontes principais precisam apresentar horários "
            "compatíveis de até cinco minutos. "
            "A média é uma referência matemática e não representa "
            "necessariamente o preço correto do mercado."
        )
    }


# ============================================================
# COMPARAÇÃO BRASILEIRA - BRL
# ============================================================

BRL_COLLECTORS = [
    ("CoinGecko", collect_coingecko),
    ("CoinMarketCap", collect_coinmarketcap),
    ("Binance", collect_binance),
    ("Foxbit", collect_foxbit),
    ("Brasil Bitcoin", collect_brasilbitcoin)
]


def compare_market_prices():
    return compare_market_group(
        "BRL",
        BRL_COLLECTORS,
        COMPLEMENTARY_SOURCES
    )


@router.get("/compare")
def compare_prices():

    try:
        return compare_market_prices()

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# COMPARAÇÃO INTERNACIONAL - USD
# ============================================================

USD_COLLECTORS = [
    ("Kraken", collect_kraken),
    ("Coinbase", collect_coinbase),
    ("Gemini", collect_gemini)
]


def compare_international_prices():

    return compare_market_group(
        "USD",
        USD_COLLECTORS
    )


@router.get("/international/compare")
def international_compare():

    try:
        return compare_international_prices()

    except HTTPException:
        raise

    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ============================================================
# MERCADO BRASILEIRO COM FALLBACK
# ============================================================

@router.get("/market")
def get_market():

    providers = BRL_COLLECTORS

    errors = {}

    for provider, collector in providers:

        try:

            result = collector()

            if result.get("status") in ("success", None):

                return {
                    "status": "success",
                    "market": "BRL",
                    "currency": "BRL",
                    "provider": provider,
                    "fallback_used": provider != "CoinGecko",
                    "data": result
                }

            errors[provider] = result.get(
                "message",
                result.get("status", "Indisponível")
            )

        except Exception as e:
            errors[provider] = str(e)

    return {
        "status": "cached_only",
        "market": "BRL",
        "currency": "BRL",
        "provider": "Database",
        "message": (
            "Fontes brasileiras indisponíveis. "
            "Dados armazenados apresentados com suas datas."
        ),
        "errors": errors,
        "data": get_database_fallback("BRL")
    }


# ============================================================
# MERCADO INTERNACIONAL COM FALLBACK
# ============================================================

@router.get("/international/market")
def get_international_market():

    errors = {}

    for provider, collector in USD_COLLECTORS:

        try:

            result = collector()

            if result.get("status") == "success":

                return {
                    "status": "success",
                    "market": "USD",
                    "currency": "USD",
                    "provider": provider,
                    "fallback_used": provider != "Kraken",
                    "data": result
                }

            errors[provider] = result.get(
                "message",
                result.get("status", "Indisponível")
            )

        except Exception as e:
            errors[provider] = str(e)

    return {
        "status": "cached_only",
        "market": "USD",
        "currency": "USD",
        "provider": "Database",
        "message": (
            "Fontes internacionais indisponíveis. "
            "Dados armazenados apresentados com suas datas."
        ),
        "errors": errors,
        "data": get_database_fallback("USD")
    }


# ============================================================
# MODO BOTH - BRL + USD
# ============================================================

@router.get("/both")
def get_both_markets():

    try:

        brl_result = compare_market_prices()

    except Exception as e:

        brl_result = {
            "status": "error",
            "market": "BRL",
            "currency": "BRL",
            "error": str(e)
        }

    try:

        usd_result = compare_international_prices()

    except Exception as e:

        usd_result = {
            "status": "error",
            "market": "USD",
            "currency": "USD",
            "error": str(e)
        }

    return {
        "system": "Zuleide",
        "mode": "BOTH",
        "status": (
            "completed"
            if (
                brl_result.get("status") == "completed"
                or usd_result.get("status") == "completed"
            )
            else "partial"
        ),

        "markets": {
            "BRL": brl_result,
            "USD": usd_result
        },

        "notice": (
            "Os mercados brasileiro e internacional são "
            "apresentados separadamente. BRL e USD nunca são "
            "somados, convertidos ou misturados nas médias. "
            "Cada mercado possui suas próprias fontes, validações "
            "e comparações."
        )
    }
