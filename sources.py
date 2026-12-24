
import os
from datetime import datetime, timezone
from typing import Optional

import httpx
import psycopg

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field


router = APIRouter(prefix="/sources", tags=["Fontes de dados"])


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
