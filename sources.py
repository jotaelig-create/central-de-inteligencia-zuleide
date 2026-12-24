
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter
from pydantic import BaseModel, Field


router = APIRouter(prefix="/sources", tags=["Fontes de dados"])


class Source(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    category: str
    api_url: str
    description: Optional[str] = None


sources = []


@router.get("/")
def list_sources():
    return {
        "total": len(sources),
        "sources": sources
    }


@router.post("/")
def register_source(source: Source):
    new_source = source.model_dump()
    new_source["id"] = len(sources) + 1
    new_source["status"] = "registered"
    new_source["created_at"] = datetime.now(timezone.utc).isoformat()

    sources.append(new_source)

    return {
        "message": "Fonte cadastrada com sucesso.",
        "source": new_source
    }
