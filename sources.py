
import os
import time
from datetime import datetime, timezone, timedelta
from typing import Optional

import httpx
import psycopg

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field


router = APIRouter(prefix="/sources", tags=["Fontes de dados"])

market_cache = {}
CACHE_DURATION = 60
COINGECKO_COOLDOWN = 300
MAX_DATA_AGE_MINUTES = 30
MAX_COMPARISON_TIME_DIFFERENCE_MINUTES = 5
MAX_DIVERGENCE_PERCENT = 2.0


class Source(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    category: str
    api_url: str
    description: Optional[str] = None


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
                CREATE INDEX IF NOT EXISTS idx_market_history_symbol_date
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


def save_market_history(prices):
    create_table()
    collected_at = datetime.now(timezone.utc)

    with get_connection() as conn:
        with conn.cursor() as cur:
            for item in prices:
                updated_at = item.get("last_updated")

                if isinstance(updated_at, str):
                    updated_at = datetime.fromisoformat(
                        updated_at.replace("Z", "+00:00")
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

    if not row or not row[0]:
        return False

    return row[0] > datetime.now(timezone.utc)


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
            """, (source, datetime.now(timezone.utc)))

        conn.commit()


def get_database_fallback():
    records = get_latest_prices()
    results = []
    now = datetime.now(timezone.utc)

    for item in records:
        collected_at = item["collected_at"]
        age_minutes = None

        if collected_at:
            age_minutes = round(
                (now - collected_at).total_seconds() / 60,
                2
            )

        results.append({
            **item,
            "cached": True,
            "data_age_minutes": age_minutes,
            "is_stale": (
                age_minutes is None
                or age_minutes > MAX_DATA_AGE_MINUTES
            )
        })

    return results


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

    headers = {
        "X-CMC_PRO_API_KEY": api_key
    }

    params = {
        "symbol": "BTC,ETH,SOL",
        "convert": "BRL"
    }

    try:
        response = httpx.get(
            url,
            headers=headers,
            params=params,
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

        for symbol in ["BTC", "ETH", "SOL"]:
            coin = data.get(symbol)

            if not coin:
                continue

            quote = coin.get("quote", {}).get("BRL", {})
            price = quote.get("price")
            updated_at = quote.get("last_updated")

            if price is None or float(price) <= 0 or not updated_at:
                continue

            prices.append({
                "symbol": symbol,
                "price": price,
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
                """, (source.name, source.api_url))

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


@router.get("/coingecko")
def collect_coingecko():
    source_name = "CoinGecko"

    try:
        if get_source_cooldown(source_name):
            return {
                "source": source_name,
                "status": "cooldown",
                "message": "Consultas temporariamente suspensas.",
                "fallback": get_database_fallback()
            }

        url = (
            "https://api.coingecko.com/api/v3/simple/price"
            "?ids=bitcoin,ethereum,solana"
            "&vs_currencies=brl"
            "&include_last_updated_at=true"
        )

        response = httpx.get(url, timeout=20)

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
                "price": price,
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


@router.get("/coinmarketcap")
def coinmarketcap_route():
    return collect_coinmarketcap()


@router.get("/history")
def get_market_history(
    symbol: Optional[str] = None,
    limit: int = Query(default=100, ge=1, le=500)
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
                    """, (symbol, limit))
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


def validate_market_record(record):
    now = datetime.now(timezone.utc)

    symbol, price, currency, source, updated_at, collected_at = record

    reasons = []

    if price is None or price <= 0:
        reasons.append("Preço inválido ou menor que zero.")

    if not source:
        reasons.append("Origem dos dados não identificada.")

    if not currency:
        reasons.append("Moeda de referência não identificada.")

    if collected_at is None:
        reasons.append("Data de coleta ausente.")
    elif collected_at > now + timedelta(minutes=5):
        reasons.append("Data de coleta está no futuro.")
    elif now - collected_at > timedelta(
        minutes=MAX_DATA_AGE_MINUTES
    ):
        reasons.append("Registro coletado há mais de 30 minutos.")

    if updated_at is None:
        reasons.append("Data de atualização da fonte ausente.")
    elif updated_at > now + timedelta(minutes=5):
        reasons.append("Atualização da fonte está no futuro.")
    elif now - updated_at > timedelta(
        minutes=MAX_DATA_AGE_MINUTES
    ):
        reasons.append("Dados da fonte estão desatualizados.")

    status = "attention" if reasons else "valid_single_source"

    return {
        "symbol": symbol,
        "price": price,
        "currency": currency,
        "source": source,
        "source_updated_at": updated_at,
        "collected_at": collected_at,
        "status": status,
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


@router.get("/market")
def get_market():
    try:
        try:
            gecko = collect_coingecko()

            if gecko.get("status") == "success":
                return {
                    "status": "success",
                    "provider": "CoinGecko",
                    "fallback_used": False,
                    "data": gecko
                }

        except Exception:
            pass

        try:
            cmc = collect_coinmarketcap()

            return {
                "status": "success",
                "provider": "CoinMarketCap",
                "fallback_used": True,
                "data": cmc
            }

        except Exception:
            pass

        fallback = get_database_fallback()

        return {
            "status": "cached_only",
            "provider": "Supabase",
            "message": (
                "Fontes externas indisponíveis. "
                "Dados armazenados apresentados com suas datas."
            ),
            "data": fallback
        }

    except Exception as e:
        raise HTTPException(
            status_code=503,
            detail=str(e)
        )


def parse_market_timestamp(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)

        return value

    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)

            return parsed

        except ValueError:
            return None

    return None


def compare_market_prices():
    now = datetime.now(timezone.utc)

    gecko_data = None
    cmc_data = None

    source_status = {
        "CoinGecko": "not_checked",
        "CoinMarketCap": "not_checked"
    }

    # Consulta CoinGecko
    try:
        gecko_result = collect_coingecko()

        if gecko_result.get("status") == "success":
            gecko_data = gecko_result
            source_status["CoinGecko"] = "available"
        else:
            source_status["CoinGecko"] = gecko_result.get(
                "status",
                "unavailable"
            )

    except Exception as e:
        source_status["CoinGecko"] = "error"
        source_status["CoinGecko_error"] = str(e)

    # Consulta CoinMarketCap independentemente da primeira fonte
    try:
        cmc_data = collect_coinmarketcap()
        source_status["CoinMarketCap"] = "available"

    except Exception as e:
        source_status["CoinMarketCap"] = "error"
        source_status["CoinMarketCap_error"] = str(e)

    gecko_prices = {
        item["symbol"]: item
        for item in (gecko_data or {}).get("prices", [])
    }

    cmc_prices = {
        item["symbol"]: item
        for item in (cmc_data or {}).get("prices", [])
    }

    results = []

    for symbol in ["BTC", "ETH", "SOL"]:
        gecko = gecko_prices.get(symbol)
        cmc = cmc_prices.get(symbol)

        # Nenhuma fonte disponível
        if not gecko and not cmc:
            results.append({
                "symbol": symbol,
                "status": "unavailable",
                "message": (
                    "Nenhuma fonte forneceu cotação válida."
                )
            })
            continue

        # Apenas uma fonte disponível
        if not gecko or not cmc:
            available = gecko if gecko else cmc

            available_source = (
                "CoinGecko" if gecko else "CoinMarketCap"
            )

            price = float(available["price"])

            timestamp = parse_market_timestamp(
                available.get("last_updated")
            )

            age = None

            if timestamp:
                age = round(
                    (now - timestamp).total_seconds() / 60,
                    2
                )

            is_fresh = (
                age is not None
                and -5 <= age <= MAX_DATA_AGE_MINUTES
            )

            results.append({
                "symbol": symbol,
                "status": (
                    "single_source"
                    if is_fresh
                    else "single_source_stale"
                ),
                "available_source": available_source,
                "price": price,
                "currency": "BRL",
                "source_updated_at": timestamp,
                "data_age_minutes": age,
                "message": (
                    "Cotação disponível, mas não existe "
                    "uma segunda fonte para comparação."
                )
            })

            continue

        # Duas fontes disponíveis
        gecko_price = float(gecko["price"])
        cmc_price = float(cmc["price"])

        gecko_time = parse_market_timestamp(
            gecko.get("last_updated")
        )

        cmc_time = parse_market_timestamp(
            cmc.get("last_updated")
        )

        if gecko_price <= 0 or cmc_price <= 0:
            results.append({
                "symbol": symbol,
                "status": "invalid_price"
            })
            continue

        if not gecko_time or not cmc_time:
            results.append({
                "symbol": symbol,
                "status": "invalid_timestamp"
            })
            continue

        gecko_age = (
            now - gecko_time
        ).total_seconds() / 60

        cmc_age = (
            now - cmc_time
        ).total_seconds() / 60

        if gecko_age < -5 or cmc_age < -5:
            results.append({
                "symbol": symbol,
                "status": "invalid_timestamp",
                "message": "Uma fonte apresentou horário futuro."
            })
            continue

        if (
            gecko_age > MAX_DATA_AGE_MINUTES
            or cmc_age > MAX_DATA_AGE_MINUTES
        ):
            results.append({
                "symbol": symbol,
                "status": "stale_data",
                "message": (
                    "Uma ou ambas as cotações estão antigas."
                )
            })
            continue

        time_difference = abs(
            (gecko_time - cmc_time).total_seconds()
        ) / 60

        if (
            time_difference
            > MAX_COMPARISON_TIME_DIFFERENCE_MINUTES
        ):
            results.append({
                "symbol": symbol,
                "status": "different_update_times",
                "time_difference_minutes": round(
                    time_difference,
                    2
                ),
                "message": (
                    "Os horários das cotações são muito diferentes."
                )
            })
            continue

        divergence = (
            abs(gecko_price - cmc_price)
            / ((gecko_price + cmc_price) / 2)
        ) * 100

        results.append({
            "symbol": symbol,
            "currency": "BRL",
            "status": "compared",
            "prices": {
                "coingecko": gecko_price,
                "coinmarketcap": cmc_price
            },
            "divergence_percent": round(divergence, 4),
            "divergence_alert": (
                divergence > MAX_DIVERGENCE_PERCENT
            ),
            "time_difference_minutes": round(
                time_difference,
                2
            ),
            "source_ages_minutes": {
                "coingecko": round(gecko_age, 2),
                "coinmarketcap": round(cmc_age, 2)
            }
        })

    compared = [
        item for item in results
        if item["status"] == "compared"
    ]

    single_source = [
        item for item in results
        if item["status"] in (
            "single_source",
            "single_source_stale"
        )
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
        "comparison_available": len(compared) > 0,
        "sources": source_status,
        "total_assets": len(results),
        "compared_assets": len(compared),
        "single_source_assets": len(single_source),
        "divergence_threshold_percent": MAX_DIVERGENCE_PERCENT,
        "results": results,
        "notice": (
            "Somente ativos com duas fontes válidas, recentes "
            "e temporalmente compatíveis são comparados. "
            "Uma divergência não determina automaticamente "
            "qual fonte está correta."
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
