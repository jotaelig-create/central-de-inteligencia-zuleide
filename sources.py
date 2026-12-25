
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

SOURCE_MAX_AGE_MINUTES = {
    "CoinGecko": 30,
    "CoinMarketCap": 30,
    "Binance": 30,
    "Foxbit": 30,
    "Brasil Bitcoin": 1440
}

COMPLEMENTARY_SOURCES = [
    "Brasil Bitcoin"
]

ASSETS = ["BTC", "ETH", "SOL"]

BRASILBITCOIN_URL = (
    "https://brasilbitcoin.com.br/api/v2/ticker24h"
)

FOXBIT_URL = (
    "https://api.foxbit.com.br/rest/v3/markets/ticker/24hr"
)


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
                timestamp = timestamp / 1000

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


def get_latest_prices(source=None):

    create_table()

    with get_connection() as conn:
        with conn.cursor() as cur:

            if source:

                cur.execute("""
                    SELECT DISTINCT ON (symbol)
                        symbol,
                        price,
                        currency,
                        source,
                        source_updated_at,
                        collected_at
                    FROM market_history
                    WHERE source = %s
                    ORDER BY symbol, collected_at DESC
                """, (source,))

            else:

                cur.execute("""
                    SELECT DISTINCT ON (symbol)
                        symbol,
                        price,
                        currency,
                        source,
                        source_updated_at,
                        collected_at
                    FROM market_history
                    ORDER BY symbol, collected_at DESC
                """)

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


def get_database_fallback():

    records = get_latest_prices()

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
                (
                    now - collected_at
                ).total_seconds() / 60,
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
# COINMARKETCAP
# ============================================================

def collect_coinmarketcap():

    now = time.time()

    cached = market_cache.get("coinmarketcap")

    if cached and now - cached["time"] < CACHE_DURATION:
        return {
            **cached["data"],
            "cached": True
        }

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

        response = httpx.get(
            url,
            headers={
                "X-CMC_PRO_API_KEY": api_key
            },
            params={
                "symbol": ",".join(ASSETS),
                "convert": "BRL"
            },
            timeout=20
        )

        if response.status_code in (401, 403):

            raise HTTPException(
                status_code=response.status_code,
                detail="A CoinMarketCap recusou a chave de API."
            )

        if response.status_code == 429:

            raise HTTPException(
                status_code=429,
                detail="Limite de consultas da CoinMarketCap atingido."
            )

        response.raise_for_status()

        data = response.json().get("data", {})

        prices = []

        for symbol in ASSETS:

            coin = data.get(symbol)

            if not coin:
                continue

            quote = coin.get("quote", {}).get("BRL", {})

            price = quote.get("price")
            updated_at = quote.get("last_updated")

            if (
                price is None
                or float(price) <= 0
                or not updated_at
            ):
                continue

            prices.append({
                "symbol": symbol,
                "price": float(price),
                "currency": "BRL",
                "source": "CoinMarketCap",
                "last_updated": updated_at
            })

        if not prices:

            raise HTTPException(
                status_code=502,
                detail="Nenhum preço válido foi recebido."
            )

        save_market_history(prices)

        output = {
            "source": "CoinMarketCap",
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False
        }

        market_cache["coinmarketcap"] = {
            "time": now,
            "data": output
        }

        return output

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=502,
            detail=str(e)
        )


# ============================================================
# BRASIL BITCOIN
# ============================================================

def collect_brasilbitcoin():

    source_name = "Brasil Bitcoin"

    now = time.time()

    cached = market_cache.get("brasilbitcoin")

    if cached and now - cached["time"] < CACHE_DURATION:

        return {
            **cached["data"],
            "cached": True
        }

    try:

        response = httpx.get(
            BRASILBITCOIN_URL,
            headers={
                "Accept": "application/json",
                "User-Agent": "Zuleide-Crypto-Monitor/1.0"
            },
            timeout=20
        )

        response.raise_for_status()

        payload = response.json()

        if isinstance(payload, dict):

            if payload.get("success") is False:

                raise HTTPException(
                    status_code=502,
                    detail=(
                        "Brasil Bitcoin retornou success=false."
                    )
                )

            data = payload.get("data", [])

        elif isinstance(payload, list):

            data = payload

        else:

            raise HTTPException(
                status_code=502,
                detail="Formato de resposta inesperado da Brasil Bitcoin."
            )

        if isinstance(data, dict):
            data = [data]

        if not isinstance(data, list):

            raise HTTPException(
                status_code=502,
                detail="A lista de mercados da Brasil Bitcoin é inválida."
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

            price = item.get("lastPrice")

            try:
                price = float(price)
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

            prices.append({
                "symbol": symbol,
                "price": price,
                "currency": "BRL",
                "source": source_name,
                "last_updated": close_time,
                "market_open_time": open_time,
                "market_close_time": close_time,
                "volume": item.get("volume"),
                "brl_volume": item.get("brlVolume"),
                "trade_count": item.get("count"),
                "timestamp_type": "market_interval_close"
            })

        if not prices:

            raise HTTPException(
                status_code=502,
                detail=(
                    "Brasil Bitcoin não retornou pares BRL "
                    "válidos para BTC, ETH ou SOL."
                )
            )

        save_market_history(prices)

        output = {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": BRASILBITCOIN_URL
        }

        market_cache["brasilbitcoin"] = {
            "time": now,
            "data": output
        }

        return output

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=502,
            detail=(
                "Erro ao consultar Brasil Bitcoin: "
                f"{str(e)}"
            )
        )


# ============================================================
# FOXBIT
# ============================================================

def collect_foxbit():

    source_name = "Foxbit"

    now = time.time()

    cached = market_cache.get("foxbit")

    if cached and now - cached["time"] < CACHE_DURATION:

        return {
            **cached["data"],
            "cached": True
        }

    market_mapping = {
        "btcbrl": "BTC",
        "ethbrl": "ETH",
        "solbrl": "SOL"
    }

    try:

        response = httpx.get(
            FOXBIT_URL,
            headers={
                "Accept": "application/json",
                "User-Agent": "Zuleide-Crypto-Monitor/1.0"
            },
            timeout=20
        )

        response.raise_for_status()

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
                detail="Formato de resposta inesperado da Foxbit."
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

            price = last_trade.get("price")
            trade_date = last_trade.get("date")

            try:
                price = float(price)
            except (TypeError, ValueError):
                continue

            if price <= 0 or not trade_date:
                continue

            updated_at = parse_market_timestamp(trade_date)

            if updated_at is None:
                continue

            prices.append({
                "symbol": symbol,
                "price": price,
                "currency": "BRL",
                "source": source_name,
                "last_updated": updated_at,
                "timestamp_type": "last_trade",
                "market": market,
                "trade_count": item.get(
                    "rolling_24h", {}
                ).get("trades_count"),
                "bid": item.get("best_bid"),
                "ask": item.get("best_ask")
            })

        if not prices:

            raise HTTPException(
                status_code=502,
                detail=(
                    "Foxbit não retornou negociações válidas "
                    "para BTC, ETH ou SOL."
                )
            )

        save_market_history(prices)

        output = {
            "source": source_name,
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False,
            "endpoint": FOXBIT_URL
        }

        market_cache["foxbit"] = {
            "time": now,
            "data": output
        }

        return output

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Foxbit: {str(e)}"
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

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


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

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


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

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


# ============================================================
# COINGECKO
# ============================================================

@router.get("/coingecko")
def collect_coingecko():

    source_name = "CoinGecko"

    try:

        if get_source_cooldown(source_name):

            return {
                "source": source_name,
                "status": "cooldown",
                "message": (
                    "Consultas temporariamente suspensas."
                ),
                "fallback": get_database_fallback()
            }

        url = (
            "https://api.coingecko.com/api/v3/simple/price"
            "?ids=bitcoin,ethereum,solana"
            "&vs_currencies=brl"
            "&include_last_updated_at=true"
        )

        response = httpx.get(
            url,
            timeout=20
        )

        if response.status_code == 429:

            set_source_cooldown(
                source_name,
                COINGECKO_COOLDOWN
            )

            return {
                "source": source_name,
                "status": "rate_limited",
                "message": (
                    "CoinGecko limitou temporariamente as consultas."
                ),
                "fallback": get_database_fallback()
            }

        response.raise_for_status()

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

            updated_at = None

            if timestamp:

                updated_at = datetime.fromtimestamp(
                    timestamp,
                    timezone.utc
                )

            prices.append({
                "symbol": symbol,
                "price": float(price),
                "currency": "BRL",
                "source": source_name,
                "last_updated": updated_at
            })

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

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=502,
            detail=str(e)
        )


# ============================================================
# ROTAS INDIVIDUAIS
# ============================================================

@router.get("/coinmarketcap")
def coinmarketcap_route():

    return collect_coinmarketcap()


@router.get("/binance")
def collect_binance():

    source_name = "Binance"

    now = time.time()

    cached = market_cache.get("binance")

    if cached and now - cached["time"] < CACHE_DURATION:

        return {
            **cached["data"],
            "cached": True
        }

    url = (
        "https://data-api.binance.vision/api/v3/ticker/24hr"
    )

    try:

        response = httpx.get(
            url,
            params={
                "symbols": '["BTCBRL","ETHBRL","SOLBRL"]'
            },
            timeout=20
        )

        response.raise_for_status()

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

            price = item.get("lastPrice")
            close_time = item.get("closeTime")

            if (
                price is None
                or float(price) <= 0
                or not close_time
            ):
                continue

            updated_at = parse_market_timestamp(
                close_time
            )

            prices.append({
                "symbol": symbol,
                "price": float(price),
                "currency": "BRL",
                "source": source_name,
                "last_updated": updated_at
            })

        if not prices:

            raise HTTPException(
                status_code=502,
                detail=(
                    "Binance não retornou pares BRL válidos "
                    "para BTC, ETH e SOL."
                )
            )

        save_market_history(prices)

        output = {
            "source": "Binance",
            "status": "success",
            "total": len(prices),
            "prices": prices,
            "cached": False
        }

        market_cache["binance"] = {
            "time": now,
            "data": output
        }

        return output

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar Binance: {str(e)}"
        )


@router.get("/brasilbitcoin")
def brasilbitcoin_route():

    return collect_brasilbitcoin()


@router.get("/foxbit")
def foxbit_route():

    return collect_foxbit()


# ============================================================
# HISTÓRICO
# ============================================================

@router.get("/history")
def get_market_history(
    symbol: Optional[str] = None,
    limit: int = Query(
        default=100,
        ge=1,
        le=500
    )
):

    try:

        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:

                if symbol:

                    cur.execute("""
                        SELECT
                            id,
                            symbol,
                            price,
                            currency,
                            source,
                            source_updated_at,
                            collected_at
                        FROM market_history
                        WHERE UPPER(symbol) = UPPER(%s)
                        ORDER BY collected_at DESC
                        LIMIT %s
                    """, (
                        symbol,
                        limit
                    ))

                else:

                    cur.execute("""
                        SELECT
                            id,
                            symbol,
                            price,
                            currency,
                            source,
                            source_updated_at,
                            collected_at
                        FROM market_history
                        ORDER BY collected_at DESC
                        LIMIT %s
                    """, (limit,))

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

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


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
            collected_at = collected_at.replace(
                tzinfo=timezone.utc
            )

        if collected_at > now + timedelta(minutes=5):

            reasons.append(
                "Data de coleta está no futuro."
            )

        elif now - collected_at > timedelta(
            minutes=MAX_DATA_AGE_MINUTES
        ):

            reasons.append(
                "Registro coletado há mais de 30 minutos."
            )

    if updated_at is None:

        reasons.append(
            "Data de atualização da fonte ausente."
        )

    else:

        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(
                tzinfo=timezone.utc
            )

        if updated_at > now + timedelta(minutes=5):

            reasons.append(
                "Atualização da fonte está no futuro."
            )

        elif now - updated_at > timedelta(
            minutes=source_max_age
        ):

            reasons.append(
                f"Dados da fonte desatualizados. "
                f"Limite: {source_max_age} minutos."
            )

    status = (
        "attention"
        if reasons
        else "valid_single_source"
    )

    return {
        "symbol": symbol,
        "price": price,
        "currency": currency,
        "source": source,
        "source_updated_at": updated_at,
        "collected_at": collected_at,
        "source_max_age_minutes": source_max_age,
        "status": status,
        "checks": {
            "positive_price": (
                price is not None and price > 0
            ),
            "identified_source": bool(source),
            "identified_currency": bool(currency),
            "collection_date_present": (
                collected_at is not None
            ),
            "source_date_present": (
                updated_at is not None
            ),
            "cross_source_consistency": "not_checked"
        },
        "reasons": reasons
    }


@router.get("/validation")
def validate_market_data():

    try:

        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT DISTINCT ON (symbol)
                        symbol,
                        price,
                        currency,
                        source,
                        source_updated_at,
                        collected_at
                    FROM market_history
                    ORDER BY symbol, collected_at DESC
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
            "total_assets": len(results),
            "valid": valid_count,
            "attention": attention_count,
            "cross_source_comparison": "not_checked",
            "results": results
        }

    except Exception as e:

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


# ============================================================
# MERCADO COM FALLBACK
# ============================================================

@router.get("/market")
def get_market():

    providers = [
        ("CoinGecko", collect_coingecko),
        ("Binance", collect_binance),
        ("CoinMarketCap", collect_coinmarketcap),
        ("Foxbit", collect_foxbit),
        ("Brasil Bitcoin", collect_brasilbitcoin)
    ]

    errors = {}

    for provider, collector in providers:

        try:

            result = collector()

            if result.get("status") in ("success", None):

                return {
                    "status": "success",
                    "provider": provider,
                    "fallback_used": (
                        provider != "CoinGecko"
                    ),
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
        "provider": "Database",
        "message": (
            "Fontes externas indisponíveis. "
            "Dados armazenados apresentados com suas datas."
        ),
        "errors": errors,
        "data": get_database_fallback()
    }


# ============================================================
# COMPARAÇÃO DE PREÇOS
# ============================================================

def get_price_age(timestamp, now):

    if not timestamp:
        return None

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(
            tzinfo=timezone.utc
        )

    return (
        now - timestamp
    ).total_seconds() / 60


def compare_market_prices():

    now = datetime.now(timezone.utc)

    collectors = [
        ("CoinGecko", collect_coingecko),
        ("CoinMarketCap", collect_coinmarketcap),
        ("Binance", collect_binance),
        ("Foxbit", collect_foxbit),
        ("Brasil Bitcoin", collect_brasilbitcoin)
    ]

    source_data = {}
    source_status = {}

    for name, collector in collectors:

        try:

            result = collector()

            if result.get("status") == "success":

                source_data[name] = {
                    item["symbol"]: item
                    for item in result.get("prices", [])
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

            price = float(item["price"])

            timestamp = parse_market_timestamp(
                item.get("last_updated")
            )

            if price <= 0 or timestamp is None:

                rejected_sources.append({
                    "source": source_name,
                    "reason": (
                        "Preço ou horário inválido."
                    )
                })

                continue

            age = get_price_age(
                timestamp,
                now
            )

            source_max_age = get_source_max_age(
                source_name
            )

            if (
                age < -5
                or age > source_max_age
            ):

                rejected_sources.append({
                    "source": source_name,
                    "reason": (
                        "Cotação fora do limite de atualização."
                    ),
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
                "complementary": (
                    source_name in COMPLEMENTARY_SOURCES
                )
            })

        if not valid_prices:

            results.append({
                "symbol": symbol,
                "status": "unavailable",
                "message": (
                    "Nenhuma fonte forneceu cotação válida."
                ),
                "rejected_sources": rejected_sources
            })

            continue

        if len(valid_prices) == 1:

            item = valid_prices[0]

            results.append({
                "symbol": symbol,
                "status": "single_source",
                "available_source": item["source"],
                "price": item["price"],
                "currency": "BRL",
                "source_updated_at": item["timestamp"],
                "data_age_minutes": item["age_minutes"],
                "complementary_source": item["complementary"],
                "rejected_sources": rejected_sources
            })

            continue

        # Todas as fontes principais, incluindo Foxbit,
        # participam da sincronização de cinco minutos.
        reference_prices = [
            item for item in valid_prices
            if item["source"] not in COMPLEMENTARY_SOURCES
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

            if (
                time_difference
                > MAX_COMPARISON_TIME_DIFFERENCE_MINUTES
            ):

                results.append({
                    "symbol": symbol,
                    "status": "different_update_times",
                    "available_sources": [
                        item["source"]
                        for item in valid_prices
                    ],
                    "reference_sources": [
                        item["source"]
                        for item in reference_prices
                    ],
                    "time_difference_minutes": round(
                        time_difference,
                        2
                    ),
                    "message": (
                        "As fontes principais não possuem "
                        "horários compatíveis para comparação."
                    ),
                    "rejected_sources": rejected_sources
                })

                continue

        prices = [
            item["price"]
            for item in valid_prices
        ]

        average = sum(prices) / len(prices)

        lowest = min(prices)
        highest = max(prices)

        divergence = (
            (highest - lowest) / average
        ) * 100

        results.append({
            "symbol": symbol,
            "currency": "BRL",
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

            "reference_average": round(
                average,
                8
            ),

            "lowest_price": lowest,
            "highest_price": highest,

            "divergence_percent": round(
                divergence,
                4
            ),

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
        "status": overall_status,

        "comparison_available": (
            len(compared) > 0
        ),

        "sources": source_status,

        "total_sources": len(collectors),
        "total_assets": len(results),

        "compared_assets": len(compared),
        "single_source_assets": len(single_source),

        "divergence_threshold_percent": (
            MAX_DIVERGENCE_PERCENT
        ),

        "source_max_age_minutes": SOURCE_MAX_AGE_MINUTES,

        "complementary_sources": COMPLEMENTARY_SOURCES,

        "results": results,

        "notice": (
            "A comparação utiliza fontes com preços válidos. "
            "CoinGecko, CoinMarketCap, Binance e Foxbit "
            "precisam ter horários compatíveis de até cinco minutos. "
            "Brasil Bitcoin é uma fonte complementar, aceita "
            "com até 24 horas de idade e sem exigência de "
            "sincronização com as fontes principais. "
            "A média inclui todas as fontes aceitas e é apenas "
            "uma referência matemática, não representa "
            "necessariamente o preço correto do mercado."
        )
    }


@router.get("/compare")
def compare_prices():

    try:

        return compare_market_prices()

    except HTTPException:
        raise

    except Exception as e:

        raise HTTPException(
            status_code=503,
            detail=str(e)
        )
