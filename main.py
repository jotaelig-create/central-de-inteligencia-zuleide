
from fastapi import FastAPI

from sources import router as sources_router

app = FastAPI(
    title="Central de Inteligência Zuleide",
    description="Sistema central de coleta, organização e análise de informações sobre criptomoedas.",
    version="1.1.0"
)

app.include_router(sources_router)


@app.get("/")
def inicio():
    return {
        "sistema": "Central de Inteligência Zuleide",
        "status": "online",
        "mensagem": "A Central de Inteligência está funcionando."
    }


@app.get("/health")
def verificar_saude():
    return {
        "status": "healthy",
        "sistema": "Zuleide"
    }
