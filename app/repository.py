"""
Camada de acesso a dados. Concentra toda a lógica de leitura/escrita no
MongoDB, mantendo as rotas (routers) finas e fáceis de testar.

Aqui também vive a implementação do padrão Outbox: ao criar um pedido,
gravamos na mesma operação lógica o pedido em si E um evento pendente de
publicação. Isso garante que nenhum pedido seja perdido só porque o
RabbitMQ ou o Kafka estavam fora do ar no momento do cadastro — a
publicação é feita de forma assíncrona por um worker separado
(app/workers/outbox_dispatcher.py), que reenvia o evento até ter sucesso.
"""
import uuid
from datetime import datetime, timezone


def _agora() -> datetime:
    return datetime.now(timezone.utc)


async def criar_pedido(pedidos_col, outbox_col, dados) -> dict:
    pedido_id = str(uuid.uuid4())
    criado_em = _agora()

    pedido_doc = {
        "_id": pedido_id,
        "cliente": dados.cliente,
        "produto": dados.produto,
        "quantidade": dados.quantidade,
        "status": "PENDENTE",
        "criado_em": criado_em,
    }
    await pedidos_col.insert_one(pedido_doc)

    evento_doc = {
        "_id": str(uuid.uuid4()),
        "pedido_id": pedido_id,
        "tipo_evento": "PEDIDO_CRIADO",
        "payload": {
            "pedido_id": pedido_id,
            "cliente": dados.cliente,
            "produto": dados.produto,
            "quantidade": dados.quantidade,
            "status": "PENDENTE",
        },
        "status": "PENDENTE",
        "criado_em": criado_em,
        "enviado_em": None,
    }
    await outbox_col.insert_one(evento_doc)

    return pedido_doc


async def listar_pedidos(pedidos_col) -> list[dict]:
    cursor = pedidos_col.find().sort("criado_em", -1)
    return [doc async for doc in cursor]


async def buscar_pedido(pedidos_col, pedido_id: str) -> dict | None:
    return await pedidos_col.find_one({"_id": pedido_id})


async def listar_eventos_do_pedido(outbox_col, confirmacoes_col, pedido_id: str):
    eventos_outbox = [e async for e in outbox_col.find({"pedido_id": pedido_id})]
    confirmacoes = [c async for c in confirmacoes_col.find({"pedido_id": pedido_id})]
    return eventos_outbox, confirmacoes
