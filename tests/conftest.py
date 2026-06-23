"""
Fixtures compartilhadas pelos testes.

Os testes NÃO dependem de MongoDB, RabbitMQ ou Kafka reais. As coleções do
Mongo são substituídas por um banco em memória (mongomock-motor), via
`app.dependency_overrides`. Como o `lifespan` da aplicação (que inicia o
worker do outbox e abriria conexão com os brokers) só é executado quando o
servidor ASGI dispara os eventos de startup/shutdown — e o `ASGITransport`
usado aqui não dispara esses eventos —, os testes ficam isolados de
qualquer infraestrutura externa.
"""
import pytest
from httpx import ASGITransport, AsyncClient
from mongomock_motor import AsyncMongoMockClient

from app import database
from app.main import app


@pytest.fixture
def banco_em_memoria():
    cliente = AsyncMongoMockClient()
    return cliente["pedidos_db_test"]


@pytest.fixture(autouse=True)
def sobrescrever_dependencias(banco_em_memoria):
    pedidos_col = banco_em_memoria["pedidos"]
    outbox_col = banco_em_memoria["outbox_events"]
    confirmacoes_col = banco_em_memoria["confirmacoes_externas"]

    app.dependency_overrides[database.get_pedidos_collection] = lambda: pedidos_col
    app.dependency_overrides[database.get_outbox_collection] = lambda: outbox_col
    app.dependency_overrides[database.get_confirmacoes_collection] = lambda: confirmacoes_col

    yield

    app.dependency_overrides.clear()


@pytest.fixture
async def client():
    transporte = ASGITransport(app=app)
    async with AsyncClient(transport=transporte, base_url="http://testserver") as ac:
        yield ac
