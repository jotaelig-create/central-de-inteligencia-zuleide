
import os
from datetime import datetime, timezone
from typing import Optional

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
        raise RuntimeError("DATABASE_URL não configurada.")

    return psycopg.connect(database_url)


def create_table():
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS sources (
                    id BIGSERIAL PRIMARY KEY,
                    name VARCHAR(100) NOT NULL,
                    category TEXT NOT NULL,
                    api_url TEXT NOT NULL,
                    description TEXT,
                    status TEXT NOT NULL DEFAULT 'registered',
                    created_at TIMESTAMPTZ NOT NULL
                )
            """)


@router.get("/test-connection")
def test_connection():
    try:
        with get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                result = cursor.fetchone()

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

        with get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT id, name, category, api_url,
                           description, status, created_at
                    FROM sources
                    ORDER BY id
                """)

                rows = cursor.fetchall()

        return {
            "total": len(rows),
            "sources": [
                {
                    "id": row[0],
                    "name": row[1],
                    "category": row[2],
                    "api_url": row[3],
                    "description": row[4],
                    "status": row[5],
                    "created_at": row[6].isoformat()
                }
                for row in rows
            ]
        }

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Erro ao consultar as fontes de dados."
        )


@router.post("/")
def register_source(source: Source):
    try:
        create_table()

        with get_connection() as connection:
            with connection.cursor() as cursor:

                cursor.execute("""
                    SELECT id
                    FROM sources
                    WHERE LOWER(name) = LOWER(%s)
                       OR LOWER(api_url) = LOWER(%s)
                    LIMIT 1
                """, (source.name.strip(), source.api_url.strip()))

                existing = cursor.fetchone()

                if existing:
                    raise HTTPException(
                        status_code=409,
                        detail="Essa fonte já está cadastrada."
                    )

                cursor.execute("""
                    INSERT INTO sources
                    (name, category, api_url, description, status, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING id
                """, (
                    source.name.strip(),
                    source.category,
                    source.api_url.strip(),
                    source.description,
                    "registered",
                    datetime.now(timezone.utc)
                ))

                new_id = cursor.fetchone()[0]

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
            detail="Erro ao cadastrar a fonte de dados."
        )
