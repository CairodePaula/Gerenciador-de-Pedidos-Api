"""
Conexão com o MongoDB e funções de dependência (Depends) que expõem as
coleções utilizadas pela aplicação.

As coleções são expostas como funções (e não como objetos globais usados
diretamente nas rotas) justamente para permitir que os testes automatizados
substituam o banco real por um banco em memória (mongomock), sem precisar
derrubar nenhum container.
"""
import os

import motor.motor_asyncio

MONGO_URL = os.getenv("MONGO_URL", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "pedidos_db")

_client = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URL)
_database = _client[MONGO_DB]

# Coleções do recurso "pedidos"
pedidos_collection = _database["pedidos"]

# Coleção do padrão Outbox: cada evento de domínio gerado é gravado aqui
# antes de ser publicado nos brokers. Um worker em background é responsável
# por publicar e marcar como ENVIADO.
outbox_collection = _database["outbox_events"]

# Coleção alimentada pelo serviço "consumer", que simula um sistema externo
# recebendo e confirmando o processamento dos eventos publicados.
confirmacoes_collection = _database["confirmacoes_externas"]


def get_pedidos_collection():
    return pedidos_collection


def get_outbox_collection():
    return outbox_collection


def get_confirmacoes_collection():
    return confirmacoes_collection
