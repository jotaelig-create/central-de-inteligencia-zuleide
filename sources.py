import os
import math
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
    "CoinGecko", "CoinMarketCap", "Binance", "Foxbit", "Brasil Bitcoin"
]
USD_SOURCES = ["Kraken", "Coinbase", "Gemini"]

SOURCE_MAX_AGE_MINUTES = {
    "CoinGecko": 30,
    "CoinMarketCap": 30,
    "Binance": 30,
    "Foxbit": 30,
    "Brasil Bitcoin": 30,
    "Kraken": 30,
    "Coinbase": 30,
    "Gemini": 30,
}

COMPLEMENTARY_SOURCES = ["Brasil Bitcoin"]

BRASILBITCOIN_URL = "https://brasilbitcoin.com.br/api/v2/ticker24h"
FOXBIT_URL = "https://api.foxbit.com.br/rest/v3/markets/ticker/24hr"
KRAKEN_URL = "https://api.kraken.com/0/public/Ticker"
COINBASE_URL = "https://api.exchange.coinbase.com"
GEMINI_URL = "https://api.gemini.com/v1/pubticker"


# ============================================================
# MODELOS E UTILITÁRIOS
# ============================================================

class Source(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    category: str
    api_url: str
    description: Optional[str] = None


def is_valid_price(value):
    """Aceita apenas preços numéricos, finitos e maiores que zero."""
    try:
        number = float(value)
        return math.isfinite(number) and number > 0
    except (TypeError, ValueError, OverflowError):
        return False


def safe_float(value, default=None):
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError, OverflowError):
        return default


def parse_market_timestamp(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    if isinstance(value, (int, float)):
        try:
            timestamp = float(value)
            if not math.isfinite(timestamp):
                return None
            if timestamp > 100000000000:
                timestamp /= 1000
            return datetime.fromtimestamp(timestamp, timezone.utc)
        except (ValueError, OSError, OverflowError):
            return None

    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except ValueError:
            return None
    return None


def get_source_max_age(source):
    return SOURCE_MAX_AGE_MINUTES.get(source, MAX_DATA_AGE_MINUTES)


def get_age_minutes(timestamp, now=None):
    if timestamp is None:
        return None
    now = now or datetime.now(timezone.utc)
    timestamp = parse_market_timestamp(timestamp)
    if timestamp is None:
        return None
    return (now - timestamp).total_seconds() / 60


def http_get(url, params=None, headers=None, timeout=20):
    response = httpx.get(
        url, params=params, headers=headers, timeout=timeout
    )
    response.raise_for_status()
    return response


def cached_result(cache_key):
    cached = market_cache.get(cache_key)
    if cached and time.time() - cached["time"] < CACHE_DURATION:
        return {**cached["data"], "cached": True}
    return None


def save_cached_result(cache_key, output):
    market_cache[cache_key] = {"time": time.time(), "data": output}
    return output


def make_price(symbol, price, currency, source, timestamp, **extra):
    if not is_valid_price(price):
        raise ValueError(f"Preço inválido recebido de {source}: {price}")
    return {
        "symbol": symbol,
        "price": safe_float(price),
        "currency": currency,
        "source": source,
        "last_updated": parse_market_timestamp(timestamp),
        **extra,
    }


# ============================================================
# BANCO DE DADOS
# ============================================================

def get_connection():
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL não configurada.")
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
            # Migração compatível com bancos já existentes.
            cur.execute("""
                ALTER TABLE market_history
                ADD COLUMN IF NOT EXISTS timestamp_type VARCHAR(60)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_market_history_symbol_date
                ON market_history (symbol, collected_at DESC)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_market_history_currency
                ON market_history (currency, symbol, collected_at DESC)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_market_history_source_latest
                ON market_history (source, symbol, currency, collected_at DESC)
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS source_fetch_state (
                    source VARCHAR(100) PRIMARY KEY,
                    last_attempt_at TIMESTAMPTZ,
                    cooldown_until TIMESTAMPTZ
                )
            """)
        conn.commit()


def save_market_history(prices):
    valid_items = [
        item for item in prices
        if item.get("symbol") in ASSETS
        and item.get("currency") in ("BRL", "USD")
        and is_valid_price(item.get("price"))
    ]
    if not valid_items:
        return

    collected_at = datetime.now(timezone.utc)
    with get_connection() as conn:
        with conn.cursor() as cur:
            for item in valid_items:
                cur.execute("""
                    INSERT INTO market_history (
                        symbol, price, currency, source,
                        source_updated_at, collected_at, timestamp_type
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (
                    item["symbol"],
                    safe_float(item["price"]),
                    item.get("currency", "BRL"),
                    item["source"],
                    parse_market_timestamp(item.get("last_updated")),
                    collected_at,
                    item.get("timestamp_type", "source_timestamp"),
                ))
        conn.commit()


def get_latest_prices(source=None, currency=None):
    create_table()
    conditions, params = [], []
    if source:
        conditions.append("source = %s")
        params.append(source)
    if currency:
        conditions.append("currency = %s")
        params.append(currency.upper())
    where = "WHERE " + " AND ".join(conditions) if conditions else ""

    # Retorna a cotação mais recente de cada combinação fonte/ativo/moeda.
    query = f"""
        SELECT DISTINCT ON (source, symbol, currency)
            symbol, price, currency, source, source_updated_at,
            collected_at, timestamp_type
        FROM market_history
        {where}
        ORDER BY source, symbol, currency, collected_at DESC
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

    return [{
        "symbol": row[0],
        "price": row[1],
        "currency": row[2],
        "source": row[3],
        "last_updated": row[4],
        "collected_at": row[5],
        "timestamp_type": row[6],
    } for row in rows]


def get_source_cooldown(source):
    create_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT cooldown_until FROM source_fetch_state WHERE source = %s",
                (source,),
            )
            row = cur.fetchone()
    return bool(row and row[0] and row[0] > datetime.now(timezone.utc))


def set_source_cooldown(source, seconds):
    now = datetime.now(timezone.utc)
    until = now + timedelta(seconds=seconds)
    create_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO source_fetch_state (source, last_attempt_at, cooldown_until)
                VALUES (%s, %s, %s)
                ON CONFLICT (source) DO UPDATE SET
                    last_attempt_at = EXCLUDED.last_attempt_at,
                    cooldown_until = EXCLUDED.cooldown_until
            """, (source, now, until))
        conn.commit()


def clear_source_cooldown(source):
    now = datetime.now(timezone.utc)
    create_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO source_fetch_state (source, last_attempt_at, cooldown_until)
                VALUES (%s, %s, NULL)
                ON CONFLICT (source) DO UPDATE SET
                    last_attempt_at = EXCLUDED.last_attempt_at,
                    cooldown_until = NULL
            """, (source, now))
        conn.commit()


def get_database_fallback(currency=None):
    records = get_latest_prices(currency=currency)
    now = datetime.now(timezone.utc)
    results = []

    for item in records:
        collected_age = get_age_minutes(item.get("collected_at"), now)
        source_age = get_age_minutes(item.get("last_updated"), now)
        source_limit = get_source_max_age(item["source"])

        # Timestamp de coleta não substitui timestamp real da cotação.
        stale = (
            collected_age is None
            or collected_age < -5
            or collected_age > MAX_DATA_AGE_MINUTES
            or source_age is None
            or source_age < -5
            or source_age > source_limit
            or not is_valid_price(item.get("price"))
        )
        results.append({
            **item,
            "cached": True,
            "collection_age_minutes": (
                round(collected_age, 2) if collected_age is not None else None
            ),
            "source_data_age_minutes": (
                round(source_age, 2) if source_age is not None else None
            ),
            "source_max_age_minutes": source_limit,
            "data_age_minutes": (
                round(source_age, 2) if source_age is not None else None
            ),
            "is_stale": stale,
        })
    return results


# ============================================================
# COLETORES BRL
# ============================================================

def collect_coinmarketcap():
    cached = cached_result("coinmarketcap")
    if cached:
        return cached

    api_key = os.getenv("COINMARKETCAP_API_KEY")
    if not api_key:
        raise HTTPException(500, "Chave da CoinMarketCap não configurada.")

    url = (
        "https://pro-api.coinmarketcap.com/v1/"
        "cryptocurrency/quotes/latest"
    )
    try:
        response = http_get(
            url,
            headers={"X-CMC_PRO_API_KEY": api_key},
            params={"symbol": ",".join(ASSETS), "convert": "BRL"},
        )
        data = response.json().get("data", {})
        prices = []
        for symbol in ASSETS:
            coin = data.get(symbol)
            if not coin:
                continue
            quote = coin.get("quote", {}).get("BRL", {})
            price = quote.get("price")
            updated = quote.get("last_updated")
            if not is_valid_price(price) or not updated:
                continue
            prices.append(make_price(
                symbol, price, "BRL", "CoinMarketCap", updated,
                timestamp_type="source_updated_at",
            ))
        if not prices:
            raise HTTPException(502, "Nenhum preço válido recebido da CoinMarketCap.")
        save_market_history(prices)
        return save_cached_result("coinmarketcap", {
            "source": "CoinMarketCap", "status": "success",
            "total": len(prices), "prices": prices, "cached": False,
        })
    except HTTPException:
        raise
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status in (401, 403):
            detail = "A CoinMarketCap recusou a chave de API."
        elif status == 429:
            detail = "Limite de consultas da CoinMarketCap atingido."
        else:
            detail = f"Erro HTTP da CoinMarketCap: {status}"
        raise HTTPException(status, detail)
    except Exception:
        raise HTTPException(502, "Falha ao consultar CoinMarketCap.")


def collect_brasilbitcoin():
    source = "Brasil Bitcoin"
    cached = cached_result("brasilbitcoin")
    if cached:
        return cached
    try:
        response = http_get(BRASILBITCOIN_URL, headers={
            "Accept": "application/json",
            "User-Agent": "Zuleide-Crypto-Monitor/1.0",
        })
        payload = response.json()
        if isinstance(payload, dict):
            if payload.get("success") is False:
                raise HTTPException(502, "Brasil Bitcoin retornou success=false.")
            data = payload.get("data", [])
        elif isinstance(payload, list):
            data = payload
        else:
            raise HTTPException(502, "Formato inesperado da Brasil Bitcoin.")
        if isinstance(data, dict):
            data = [data]
        if not isinstance(data, list):
            raise HTTPException(502, "Lista de mercados da Brasil Bitcoin inválida.")

        prices = []
        for item in data:
            if not isinstance(item, dict):
                continue
            pair = str(item.get("pair", "")).upper()
            if not pair.endswith("BRL"):
                continue
            symbol = pair[:-3]
            price = item.get("lastPrice")
            if symbol not in ASSETS or not is_valid_price(price):
                continue
            close_time = parse_market_timestamp(item.get("closeTime"))
            open_time = parse_market_timestamp(item.get("openTime"))
            prices.append(make_price(
                symbol, price, "BRL", source, close_time,
                market_open_time=open_time,
                market_close_time=close_time,
                volume=item.get("volume"),
                brl_volume=item.get("brlVolume"),
                trade_count=item.get("count"),
                timestamp_type="market_interval_close",
            ))
        if not prices:
            raise HTTPException(502, "Brasil Bitcoin não retornou pares BRL válidos.")
        save_market_history(prices)
        return save_cached_result("brasilbitcoin", {
            "source": source, "status": "success", "total": len(prices),
            "prices": prices, "cached": False, "endpoint": BRASILBITCOIN_URL,
        })
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Erro ao consultar Brasil Bitcoin.")


def collect_foxbit():
    source = "Foxbit"
    cached = cached_result("foxbit")
    if cached:
        return cached
    mapping = {"btcbrl": "BTC", "ethbrl": "ETH", "solbrl": "SOL"}
    try:
        response = http_get(FOXBIT_URL, headers={
            "Accept": "application/json",
            "User-Agent": "Zuleide-Crypto-Monitor/1.0",
        })
        payload = response.json()
        data = payload.get("data", payload.get("result", [])) if isinstance(payload, dict) else payload
        if isinstance(data, dict):
            data = [data]
        if not isinstance(data, list):
            raise HTTPException(502, "Formato inesperado da Foxbit.")

        prices = []
        for item in data:
            if not isinstance(item, dict):
                continue
            market = str(item.get("market_symbol", item.get("market", ""))).lower()
            symbol = mapping.get(market)
            trade = item.get("last_trade", {})
            if symbol not in ASSETS or not isinstance(trade, dict):
                continue
            price = trade.get("price")
            updated = parse_market_timestamp(trade.get("date"))
            if not is_valid_price(price) or updated is None:
                continue
            rolling = item.get("rolling_24h", {})
            if not isinstance(rolling, dict):
                rolling = {}
            prices.append(make_price(
                symbol, price, "BRL", source, updated,
                timestamp_type="last_trade",
                market=market,
                trade_count=rolling.get("trades_count"),
                bid=item.get("best_bid"),
                ask=item.get("best_ask"),
            ))
        if not prices:
            raise HTTPException(502, "Foxbit não retornou negociações válidas.")
        save_market_history(prices)
        return save_cached_result("foxbit", {
            "source": source, "status": "success", "total": len(prices),
            "prices": prices, "cached": False, "endpoint": FOXBIT_URL,
        })
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Erro ao consultar Foxbit.")


def collect_coingecko():
    source = "CoinGecko"
    try:
        if get_source_cooldown(source):
            return {
                "source": source, "status": "cooldown",
                "message": "Consultas temporariamente suspensas.",
                "fallback": get_database_fallback("BRL"),
            }
        url = (
            "https://api.coingecko.com/api/v3/simple/price"
            "?ids=bitcoin,ethereum,solana&vs_currencies=brl"
            "&include_last_updated_at=true"
        )
        data = http_get(url).json()
        names = {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL"}
        prices = []
        for coin, symbol in names.items():
            coin_data = data.get(coin, {})
            price = coin_data.get("brl")
            updated = parse_market_timestamp(coin_data.get("last_updated_at"))
            if not is_valid_price(price) or updated is None:
                continue
            prices.append(make_price(
                symbol, price, "BRL", source, updated,
                timestamp_type="source_updated_at",
            ))
        if not prices:
            raise HTTPException(502, "CoinGecko não retornou preços válidos.")
        save_market_history(prices)
        clear_source_cooldown(source)
        return {"source": source, "status": "success", "total": len(prices),
                "prices": prices, "cached": False}
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 429:
            set_source_cooldown(source, COINGECKO_COOLDOWN)
            return {
                "source": source, "status": "rate_limited",
                "message": "CoinGecko limitou temporariamente as consultas.",
                "fallback": get_database_fallback("BRL"),
            }
        raise HTTPException(502, f"Erro HTTP CoinGecko: {exc.response.status_code}")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Falha ao consultar CoinGecko.")


def collect_binance():
    cached = cached_result("binance")
    if cached:
        return cached
    url = "https://data-api.binance.vision/api/v3/ticker/24hr"
    try:
        data = http_get(url, params={
            "symbols": '["BTCBRL","ETHBRL","SOLBRL"]'
        }).json()
        if isinstance(data, dict):
            data = [data]
        prices = []
        for item in data:
            pair = item.get("symbol", "")
            symbol = pair.replace("BRL", "") if pair else None
            price = item.get("lastPrice")
            close_time = parse_market_timestamp(item.get("closeTime"))
            if symbol not in ASSETS or not is_valid_price(price) or close_time is None:
                continue
            prices.append(make_price(
                symbol, price, "BRL", "Binance", close_time,
                timestamp_type="ticker_interval_close",
            ))
        if not prices:
            raise HTTPException(502, "Binance não retornou pares BRL válidos.")
        save_market_history(prices)
        return save_cached_result("binance", {
            "source": "Binance", "status": "success", "total": len(prices),
            "prices": prices, "cached": False,
        })
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Erro ao consultar Binance.")


# ============================================================
# COLETORES USD
# ============================================================

def collect_kraken():
    source = "Kraken"
    cached = cached_result("kraken")
    if cached:
        return cached
    pairs = ["XBTUSD", "ETHUSD", "SOLUSD"]
    mapping = {
        "XXBTZUSD": "BTC", "XBTUSD": "BTC", "BTCUSD": "BTC",
        "XETHZUSD": "ETH", "ETHUSD": "ETH", "SOLUSD": "SOL",
    }
    try:
        payload = http_get(KRAKEN_URL, params={"pair": ",".join(pairs)}).json()
        if payload.get("error"):
            raise HTTPException(502, "Kraken retornou erro na consulta.")
        prices = []
        for pair_key, item in payload.get("result", {}).items():
            symbol = mapping.get(pair_key.upper().replace("/", ""))
            close = item.get("c", [])
            price = close[0] if close else None
            if symbol not in ASSETS or not is_valid_price(price):
                continue
            # O endpoint Ticker não fornece timestamp individual do último trade.
            collected_time = datetime.now(timezone.utc)
            prices.append(make_price(
                symbol, price, "USD", source, collected_time,
                timestamp_type="collection_fallback",
                timestamp_note="Horário da coleta; não é timestamp individual do trade.",
                market=pair_key,
                volume_24h=item.get("v", [None, None])[1] if item.get("v") else None,
            ))
        if not prices:
            raise HTTPException(502, "Kraken não retornou preços USD válidos.")
        save_market_history(prices)
        return save_cached_result("kraken", {
            "source": source, "status": "success", "total": len(prices),
            "prices": prices, "cached": False, "endpoint": KRAKEN_URL,
        })
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(502, "Erro ao consultar Kraken.")


def _collect_individual_products(source, cache_key, products, url_builder, timestamp_mode):
    """Coleta cada ativo isoladamente para uma falha não cancelar os demais."""
    cached = cached_result(cache_key)
    if cached:
        return cached
    prices, errors = [], {}
    for product_id, symbol in products.items():
        try:
            response = http_get(
                url_builder(product_id),
                headers={"Accept": "application/json",
                         "User-Agent": "Zuleide-Crypto-Monitor/1.0"},
            )
            data = response.json()
            price_value = data.get("price") if source == "Coinbase" else data.get("last")
            if not is_valid_price(price_value):
                errors[symbol] = "Preço ausente ou inválido."
                continue

            timestamp = parse_market_timestamp(data.get("time")) if source == "Coinbase" else parse_market_timestamp(
                data.get("volume", {}).get("timestamp")
                if isinstance(data.get("volume"), dict) else None
            )
            if timestamp is None:
                timestamp = datetime.now(timezone.utc)
                timestamp_type = "collection_fallback"
            else:
                timestamp_type = timestamp_mode

            extra = {"timestamp_type": timestamp_type, "product_id": product_id}
            if source == "Coinbase":
                extra.update({"trade_id": data.get("trade_id"), "size": data.get("size")})
            else:
                volume = data.get("volume", {})
                extra.update({
                    "timestamp_note": "Timestamp do volume de 24h, não necessariamente do último trade.",
                    "bid": data.get("bid"),
                    "ask": data.get("ask"),
                    "base_volume": volume.get(symbol) if isinstance(volume, dict) else None,
                    "quote_volume": volume.get("USD") if isinstance(volume, dict) else None,
                })
            prices.append(make_price(symbol, price_value, "USD", source, timestamp, **extra))
        except Exception as exc:
            # Não expõe detalhes internos ou credenciais em mensagens públicas.
            errors[symbol] = type(exc).__name__

    if not prices:
        raise HTTPException(502, f"{source} não retornou preços USD válidos.")
    save_market_history(prices)
    result = {
        "source": source,
        "status": "success" if not errors else "partial",
        "total": len(prices),
        "prices": prices,
        "cached": False,
        "errors": errors,
    }
    return save_cached_result(cache_key, result)


def collect_coinbase():
    return _collect_individual_products(
        "Coinbase", "coinbase",
        {"BTC-USD": "BTC", "ETH-USD": "ETH", "SOL-USD": "SOL"},
        lambda product: f"{COINBASE_URL}/products/{product}/ticker",
        "exchange_timestamp",
    )


def collect_gemini():
    return _collect_individual_products(
        "Gemini", "gemini",
        {"btcusd": "BTC", "ethusd": "ETH", "solusd": "SOL"},
        lambda product: f"{GEMINI_URL}/{product}",
        "ticker_volume_timestamp",
    )


# ============================================================
# TESTE, CADASTRO E LISTAGEM DE FONTES
# ============================================================

@router.get("/test-connection")
def test_connection():
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                result = cur.fetchone()
        return {"database": "connected", "test": result[0]}
    except Exception:
        raise HTTPException(503, "Não foi possível conectar ao banco de dados.")


@router.get("/")
def list_sources():
    try:
        create_table()
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id, name, category, api_url, description, created_at
                    FROM sources ORDER BY id
                """)
                rows = cur.fetchall()
        return [{
            "id": r[0], "name": r[1], "category": r[2], "api_url": r[3],
            "description": r[4], "created_at": r[5],
        } for r in rows]
    except Exception:
        raise HTTPException(503, "Não foi possível listar as fontes.")


@router.post("/")
def add_source(source: Source):
    try:
        create_table()
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id FROM sources
                    WHERE LOWER(name) = LOWER(%s)
                       OR LOWER(api_url) = LOWER(%s)
                """, (source.name, source.api_url))
                if cur.fetchone():
                    raise HTTPException(409, "Esta fonte já está cadastrada.")
                cur.execute("""
                    INSERT INTO sources (name, category, api_url, description)
                    VALUES (%s, %s, %s, %s) RETURNING id
                """, (source.name, source.category, source.api_url, source.description))
                source_id = cur.fetchone()[0]
            conn.commit()
        return {"status": "success", "message": "Fonte cadastrada.", "id": source_id}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, "Não foi possível cadastrar a fonte.")


# ============================================================
# ROTAS INDIVIDUAIS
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
    limit: int = Query(default=100, ge=1, le=500),
):
    try:
        create_table()
        conditions, params = [], []
        if symbol:
            conditions.append("UPPER(symbol) = UPPER(%s)")
            params.append(symbol)
        if currency:
            conditions.append("UPPER(currency) = UPPER(%s)")
            params.append(currency)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        params.append(limit)
        query = f"""
            SELECT id, symbol, price, currency, source,
                   source_updated_at, collected_at, timestamp_type
            FROM market_history {where}
            ORDER BY collected_at DESC LIMIT %s
        """
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()
        history = [{
            "id": r[0], "symbol": r[1], "price": r[2], "currency": r[3],
            "source": r[4], "source_updated_at": r[5],
            "collected_at": r[6], "timestamp_type": r[7],
        } for r in rows]
        return {"total": len(history), "history": history}
    except Exception:
        raise HTTPException(503, "Não foi possível consultar o histórico.")


# ============================================================
# VALIDAÇÃO INDIVIDUAL POR FONTE
# ============================================================

def validate_market_record(record):
    symbol, price, currency, source, updated_at, collected_at, timestamp_type = record
    now = datetime.now(timezone.utc)
    reasons = []
    source_limit = get_source_max_age(source)
    numeric_price = safe_float(price)

    if not is_valid_price(price):
        reasons.append("Preço inválido, não finito ou menor/igual a zero.")
    if not source:
        reasons.append("Origem dos dados não identificada.")
    if currency not in ("BRL", "USD"):
        reasons.append("Moeda de referência inválida.")

    collection_age = get_age_minutes(collected_at, now)
    source_age = get_age_minutes(updated_at, now)

    if collection_age is None:
        reasons.append("Data de coleta ausente.")
    elif collection_age < -5:
        reasons.append("Data de coleta está no futuro.")
    elif collection_age > MAX_DATA_AGE_MINUTES:
        reasons.append("Registro coletado há mais de 30 minutos.")

    # Alguns tickers não possuem timestamp de trade; nesses casos o horário
    # da coleta é mantido explicitamente, mas não é confundido com trade time.
    if updated_at is None:
        reasons.append("Timestamp de referência ausente.")
    elif source_age is not None and source_age < -5:
        reasons.append("Timestamp da fonte está no futuro.")
    elif source_age is not None and source_age > source_limit:
        reasons.append(f"Dados da fonte desatualizados. Limite: {source_limit} minutos.")

    return {
        "symbol": symbol,
        "price": numeric_price,
        "currency": currency,
        "source": source,
        "source_updated_at": updated_at,
        "collected_at": collected_at,
        "timestamp_type": timestamp_type,
        "source_max_age_minutes": source_limit,
        "collection_age_minutes": round(collection_age, 2) if collection_age is not None else None,
        "source_data_age_minutes": round(source_age, 2) if source_age is not None else None,
        "status": "valid_single_source" if not reasons else "attention",
        "checks": {
            "finite_positive_price": is_valid_price(price),
            "identified_source": bool(source),
            "valid_currency": currency in ("BRL", "USD"),
            "collection_date_present": collected_at is not None,
            "source_timestamp_present": updated_at is not None,
            "cross_source_consistency": "not_checked",
        },
        "reasons": reasons,
    }


@router.get("/validation")
def validate_market_data(currency: Optional[str] = None):
    try:
        create_table()
        params = []
        where = ""
        if currency:
            where = "WHERE UPPER(currency) = UPPER(%s)"
            params.append(currency)
        query = f"""
            SELECT DISTINCT ON (source, symbol, currency)
                symbol, price, currency, source, source_updated_at,
                collected_at, timestamp_type
            FROM market_history {where}
            ORDER BY source, symbol, currency, collected_at DESC
        """
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()

        results = [validate_market_record(row) for row in rows]
        valid_count = sum(r["status"] == "valid_single_source" for r in results)
        attention_count = len(results) - valid_count
        return {
            "system": "Zuleide",
            "validation": "completed",
            "currency_filter": currency,
            "total_source_asset_records": len(results),
            "valid": valid_count,
            "attention": attention_count,
            "cross_source_comparison": "not_checked",
            "results": results,
        }
    except Exception:
        raise HTTPException(503, "Não foi possível validar os registros de mercado.")


# ============================================================
# COMPARADOR UNIVERSAL
# ============================================================

def compare_market_group(currency, collectors, complementary_sources=None):
    now = datetime.now(timezone.utc)
    complementary_sources = complementary_sources or []
    source_data, source_status = {}, {}

    for name, collector in collectors:
        try:
            result = collector()
            status = result.get("status")
            prices = result.get("prices", [])
            if status in ("success", "partial") and prices:
                source_data[name] = {
                    item["symbol"]: item
                    for item in prices
                    if item.get("currency") == currency
                    and item.get("symbol") in ASSETS
                }
                source_status[name] = status
            else:
                source_status[name] = status or "unavailable"
        except Exception as exc:
            source_status[name] = "error"
            source_status[name + "_error"] = (
                exc.detail if isinstance(exc, HTTPException) else type(exc).__name__
            )

    results = []
    for symbol in ASSETS:
        valid, rejected = [], []

        for source_name, data in source_data.items():
            item = data.get(symbol)
            if not item:
                rejected.append({"source": source_name, "reason": "Ativo não retornado."})
                continue

            price = safe_float(item.get("price"))
            timestamp = parse_market_timestamp(item.get("last_updated"))
            timestamp_type = item.get("timestamp_type", "source_timestamp")

            if not is_valid_price(price):
                rejected.append({"source": source_name, "reason": "Preço inválido ou não finito."})
                continue
            if timestamp is None:
                rejected.append({"source": source_name, "reason": "Timestamp ausente ou inválido."})
                continue

            age = get_age_minutes(timestamp, now)
            limit = get_source_max_age(source_name)
            if age is None or age < -5 or age > limit:
                rejected.append({
                    "source": source_name,
                    "reason": "Cotação fora do limite de atualização.",
                    "data_age_minutes": round(age, 2) if age is not None else None,
                    "maximum_age_minutes": limit,
                })
                continue

            valid.append({
                "source": source_name,
                "price": price,
                "timestamp": timestamp,
                "age_minutes": round(age, 2),
                "maximum_age_minutes": limit,
                "complementary": source_name in complementary_sources,
                "timestamp_type": timestamp_type,
            })

        primary = [x for x in valid if not x["complementary"]]
        complementary = [x for x in valid if x["complementary"]]

        if not valid:
            results.append({
                "symbol": symbol, "currency": currency, "status": "unavailable",
                "message": "Nenhuma fonte forneceu cotação válida.",
                "rejected_sources": rejected,
            })
            continue

        # A referência matemática é formada apenas por fontes principais.
        # Fontes complementares são exibidas e comparadas à referência,
        # mas nunca alteram média, mínimo, máximo ou divergência principais.
        if len(primary) >= 2:
            times = [x["timestamp"] for x in primary]
            time_diff = (max(times) - min(times)).total_seconds() / 60
            if time_diff > MAX_COMPARISON_TIME_DIFFERENCE_MINUTES:
                results.append({
                    "symbol": symbol,
                    "currency": currency,
                    "status": "different_update_times",
                    "available_sources": [x["source"] for x in valid],
                    "reference_sources": [x["source"] for x in primary],
                    "time_difference_minutes": round(time_diff, 2),
                    "message": "As fontes principais não possuem horários compatíveis.",
                    "complementary_quotes": {
                        x["source"]: x["price"] for x in complementary
                    },
                    "rejected_sources": rejected,
                })
                continue
        else:
            time_diff = None

        if len(primary) >= 2:
            base_prices = [x["price"] for x in primary]
            average = sum(base_prices) / len(base_prices)
            lowest, highest = min(base_prices), max(base_prices)
            divergence = ((highest - lowest) / average) * 100 if average else 0
            status = "compared"
        elif len(primary) == 1:
            average = primary[0]["price"]
            lowest = highest = average
            divergence = None
            status = "single_primary_source"
        else:
            average = lowest = highest = None
            divergence = None
            status = "complementary_only"

        complementary_comparison = {}
        if average is not None:
            for quote in complementary:
                difference = ((quote["price"] - average) / average) * 100
                complementary_comparison[quote["source"]] = {
                    "price": quote["price"],
                    "difference_from_primary_average_percent": round(difference, 4),
                }

        results.append({
            "symbol": symbol,
            "currency": currency,
            "status": status,
            "source_count": len(valid),
            "primary_source_count": len(primary),
            "prices": {x["source"]: x["price"] for x in valid},
            "source_ages_minutes": {x["source"]: x["age_minutes"] for x in valid},
            "timestamp_types": {x["source"]: x["timestamp_type"] for x in valid},
            "reference_sources": [x["source"] for x in primary],
            "complementary_sources": [x["source"] for x in complementary],
            "reference_average": round(average, 8) if average is not None else None,
            "lowest_price": lowest,
            "highest_price": highest,
            "divergence_percent": round(divergence, 4) if divergence is not None else None,
            "divergence_alert": (
                divergence > MAX_DIVERGENCE_PERCENT
                if divergence is not None else None
            ),
            "complementary_comparison": complementary_comparison,
            "time_difference_minutes": round(time_diff, 2) if time_diff is not None else None,
            "rejected_sources": rejected,
        })

    compared = [x for x in results if x["status"] == "compared"]
    partial = [x for x in results if x["status"] in (
        "single_primary_source", "complementary_only"
    )]
    if compared:
        overall = "completed"
    elif partial:
        overall = "partial"
    else:
        overall = "unavailable"

    return {
        "system": "Zuleide",
        "module": "Price Comparison",
        "market": currency,
        "currency": currency,
        "status": overall,
        "comparison_available": bool(compared),
        "sources": source_status,
        "total_sources": len(collectors),
        "total_assets": len(results),
        "compared_assets": len(compared),
        "partial_assets": len(partial),
        "divergence_threshold_percent": MAX_DIVERGENCE_PERCENT,
        "source_max_age_minutes": {
            name: get_source_max_age(name) for name, _ in collectors
        },
        "complementary_sources": complementary_sources,
        "results": results,
        "notice": (
            f"Comparação exclusiva em {currency}. A média, mínimo, máximo "
            "e divergência usam somente fontes principais. Fontes complementares "
            "são exibidas separadamente e não contaminam a referência."
        ),
    }


# ============================================================
# COMPARAÇÕES BRL E USD
# ============================================================

BRL_COLLECTORS = [
    ("CoinGecko", collect_coingecko),
    ("CoinMarketCap", collect_coinmarketcap),
    ("Binance", collect_binance),
    ("Foxbit", collect_foxbit),
    ("Brasil Bitcoin", collect_brasilbitcoin),
]

USD_COLLECTORS = [
    ("Kraken", collect_kraken),
    ("Coinbase", collect_coinbase),
    ("Gemini", collect_gemini),
]


def compare_market_prices():
    return compare_market_group("BRL", BRL_COLLECTORS, COMPLEMENTARY_SOURCES)


def compare_international_prices():
    return compare_market_group("USD", USD_COLLECTORS)


@router.get("/compare")
def compare_prices():
    try:
        return compare_market_prices()
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, "Falha na comparação do mercado BRL.")


@router.get("/international/compare")
def international_compare():
    try:
        return compare_international_prices()
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, "Falha na comparação do mercado USD.")


# ============================================================
# MERCADO COM FALLBACK
# ============================================================

@router.get("/market")
def get_market():
    errors = {}
    for provider, collector in BRL_COLLECTORS:
        try:
            result = collector()
            if result.get("status") in ("success", "partial") and result.get("prices"):
                return {
                    "status": "success" if result.get("status") == "success" else "partial",
                    "market": "BRL",
                    "currency": "BRL",
                    "provider": provider,
                    "fallback_used": provider != "CoinGecko",
                    "data": result,
                }
            errors[provider] = result.get("message", result.get("status", "Indisponível"))
        except Exception as exc:
            errors[provider] = exc.detail if isinstance(exc, HTTPException) else type(exc).__name__
    return {
        "status": "cached_only",
        "market": "BRL",
        "currency": "BRL",
        "provider": "Database",
        "message": "Fontes brasileiras indisponíveis. Dados armazenados exibidos com suas idades.",
        "errors": errors,
        "data": get_database_fallback("BRL"),
    }


@router.get("/international/market")
def get_international_market():
    errors = {}
    for provider, collector in USD_COLLECTORS:
        try:
            result = collector()
            if result.get("status") in ("success", "partial") and result.get("prices"):
                return {
                    "status": "success" if result.get("status") == "success" else "partial",
                    "market": "USD",
                    "currency": "USD",
                    "provider": provider,
                    "fallback_used": provider != "Kraken",
                    "data": result,
                }
            errors[provider] = result.get("message", result.get("status", "Indisponível"))
        except Exception as exc:
            errors[provider] = exc.detail if isinstance(exc, HTTPException) else type(exc).__name__
    return {
        "status": "cached_only",
        "market": "USD",
        "currency": "USD",
        "provider": "Database",
        "message": "Fontes internacionais indisponíveis. Dados armazenados exibidos com suas idades.",
        "errors": errors,
        "data": get_database_fallback("USD"),
    }


# ============================================================
# MODO BOTH
# ============================================================

@router.get("/both")
def get_both_markets():
    try:
        brl_result = compare_market_prices()
    except Exception as exc:
        brl_result = {"status": "error", "market": "BRL", "currency": "BRL",
                      "error": exc.detail if isinstance(exc, HTTPException) else type(exc).__name__}

    try:
        usd_result = compare_international_prices()
    except Exception as exc:
        usd_result = {"status": "error", "market": "USD", "currency": "USD",
                      "error": exc.detail if isinstance(exc, HTTPException) else type(exc).__name__}

    statuses = [brl_result.get("status"), usd_result.get("status")]
    if all(s == "completed" for s in statuses):
        overall = "completed"
    elif any(s in ("completed", "partial") for s in statuses):
        overall = "partial"
    else:
        overall = "unavailable"

    return {
        "system": "Zuleide",
        "mode": "BOTH",
        "status": overall,
        "markets": {"BRL": brl_result, "USD": usd_result},
        "notice": (
            "BRL e USD são apresentados separadamente. Não são somados, "
            "convertidos ou misturados nas médias."
        ),
    }
