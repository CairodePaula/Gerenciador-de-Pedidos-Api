import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .messaging import kafka_producer, rabbitmq
from .routers import pedidos
from .workers.outbox_dispatcher import loop_dispatcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

_tarefa_dispatcher: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _tarefa_dispatcher
    _tarefa_dispatcher = asyncio.create_task(loop_dispatcher())
    yield
    if _tarefa_dispatcher is not None:
        _tarefa_dispatcher.cancel()
    await rabbitmq.fechar()
    await kafka_producer.fechar()


app = FastAPI(
    title="API de Gerenciamento de Pedidos",
    description=(
        "API para cadastro e consulta de pedidos de um e-commerce. "
        "Persiste os dados em MongoDB e propaga eventos de criação de "
        "pedido para sistemas externos via RabbitMQ e Kafka, utilizando "
        "o padrão Outbox para garantir entrega confiável mesmo em caso "
        "de instabilidade dos brokers."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(pedidos.router)


@app.get("/", tags=["Status"])
async def raiz():
    return {"servico": "API de Pedidos", "status": "online"}


@app.get("/health", tags=["Status"])
async def health():
    return {"status": "ok"}
