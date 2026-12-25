
import os
import time
from datetime import datetime, timezone
from typing import Optional

import httpx
import psycopg

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field


router = APIRouter(prefix="/sources", tags=["Fontes de dados"])


# Cache temporário para evitar chamadas repetidas
market_cache = {}
CACHE_DURATION = 60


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
                    status VARCHAR(30) DEFAULT 'active',
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            """)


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

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Não foi possível conectar ao banco de dados."
        )


@router.get("/")
def list_sources():
    try:
        create_table()

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id, name, category, api_url,
                           description, status, created_at
                    FROM sources
                    ORDER BY id
                """)

                rows = cur.fetchall()

        sources = []

        for row in rows:
            sources.append({
                "id": row[0],
                "name": row[1],
                "category": row[2],
                "api_url": row[3],
                "description": row[4],
                "status": row[5],
                "created_at": row[6]
            })

        return {
            "total": len(sources),
            "sources": sources
        }

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Não foi possível consultar as fontes."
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
                    LIMIT 1
                """, (source.name, source.api_url))

                existing = cur.fetchone()

                if existing:
                    raise HTTPException(
                        status_code=409,
                        detail="Essa fonte já está cadastrada."
                    )

                cur.execute("""
                    INSERT INTO sources
                    (name, category, api_url, description)
                    VALUES (%s, %s, %s, %s)
                    RETURNING id
                """, (
                    source.name,
                    source.category,
                    source.api_url,
                    source.description
                ))

                new_id = cur.fetchone()[0]

        return {
            "message": "Fonte cadastrada com sucesso.",
            "id": new_id,
            "source": source.model_dump()
        }

    except HTTPException:
        raise

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Não foi possível cadastrar a fonte."
        )


@router.get("/coingecko")
def collect_coingecko():
    url = (
        "https://api.coingecko.com/api/v3/simple/price"
        "?ids=bitcoin,ethereum,solana"
        "&vs_currencies=brl"
        "&include_last_updated_at=true"
    )

    try:
        response = httpx.get(url, timeout=20)
        response.raise_for_status()

        data = response.json()

        required_assets = ["bitcoin", "ethereum", "solana"]

        for asset in required_assets:
            if asset not in data or "brl" not in data[asset]:
                raise HTTPException(
                    status_code=502,
                    detail="A CoinGecko retornou dados incompletos."
                )

            if data[asset]["brl"] < 0:
                raise HTTPException(
                    status_code=502,
                    detail="A CoinGecko retornou um preço inválido."
                )

        return {
            "source": "CoinGecko",
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "currency": "BRL",
            "data": data
        }

    except HTTPException:
        raise

    except httpx.HTTPStatusError as error:
        raise HTTPException(
            status_code=502,
            detail=f"A CoinGecko respondeu com status {error.response.status_code}."
        )

    except httpx.RequestError:
        raise HTTPException(
            status_code=503,
            detail="Não foi possível acessar a CoinGecko."
        )

    except Exception:
        raise HTTPException(
            status_code=502,
            detail="Erro ao processar os dados da CoinGecko."
        )


@router.get("/coinmarketcap")
def collect_coinmarketcap():

    api_key = os.getenv("COINMARKETCAP_API_KEY")

    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="Chave da API CoinMarketCap não configurada."
        )

    cache_key = "coinmarketcap_brl"
    current_time = time.time()

    if cache_key in market_cache:
        cached = market_cache[cache_key]

        if current_time - cached["time"] < CACHE_DURATION:
            result = cached["data"].copy()
            result["cache"] = True
            return result

    url = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/quotes/latest"

    headers = {
        "X-CMC_PRO_API_KEY": api_key,
        "Accept": "application/json"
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
                status_code=502,
                detail="A CoinMarketCap recusou a chave de API. Confira a configuração no Render."
            )

        if response.status_code == 429:
            raise HTTPException(
                status_code=429,
                detail="Limite de requisições da CoinMarketCap atingido. Aguarde antes de tentar novamente."
            )

        response.raise_for_status()

        result = response.json()
        data = result.get("data", {})

        prices = {}

        for symbol in ["BTC", "ETH", "SOL"]:

            if symbol not in data:
                raise HTTPException(
                    status_code=502,
                    detail=f"Dados de {symbol} não encontrados."
                )

            quote = data[symbol].get("quote", {}).get("BRL", {})
            price = quote.get("price")

            if price is None or price <= 0:
                raise HTTPException(
                    status_code=502,
                    detail=f"Preço inválido para {symbol}."
                )

            prices[symbol] = {
                "price_brl": price,
                "last_updated": quote.get("last_updated")
            }

        output = {
            "source": "CoinMarketCap",
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "currency": "BRL",
            "data": prices,
            "cache": False
        }

        market_cache[cache_key] = {
            "time": current_time,
            "data": output
        }

        return output

    except HTTPException:
        raise

    except httpx.HTTPStatusError as error:
        raise HTTPException(
            status_code=502,
            detail=f"Erro HTTP da CoinMarketCap: {error.response.status_code}."
        )

    except httpx.RequestError:
        raise HTTPException(
            status_code=503,
            detail="Não foi possível acessar a CoinMarketCap."
        )

    except Exception:
        raise HTTPException(
            status_code=502,
            detail="Erro ao processar os dados da CoinMarketCap."
        )
