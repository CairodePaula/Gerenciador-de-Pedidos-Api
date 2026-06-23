"""
Publicação de mensagens no RabbitMQ utilizando aio-pika (cliente assíncrono).

A conexão é mantida em cache (singleton simples) e reaberta automaticamente
caso caia, evitando reconectar a cada publicação.
"""
import json
import os

import aio_pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
FILA_PEDIDOS_CRIADOS = os.getenv("RABBITMQ_QUEUE", "pedidos.criados")

_connection: aio_pika.abc.AbstractRobustConnection | None = None
_channel: aio_pika.abc.AbstractChannel | None = None


async def _obter_canal() -> aio_pika.abc.AbstractChannel:
    global _connection, _channel
    if _connection is None or _connection.is_closed:
        _connection = await aio_pika.connect_robust(RABBITMQ_URL)
        _channel = await _connection.channel()
        await _channel.declare_queue(FILA_PEDIDOS_CRIADOS, durable=True)
    return _channel


async def publicar_pedido_criado(payload: dict) -> None:
    """Publica uma mensagem mínima informando que um pedido foi criado."""
    canal = await _obter_canal()
    mensagem = aio_pika.Message(
        body=json.dumps(payload).encode("utf-8"),
        content_type="application/json",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await canal.default_exchange.publish(mensagem, routing_key=FILA_PEDIDOS_CRIADOS)


async def fechar() -> None:
    global _connection
    if _connection is not None and not _connection.is_closed:
        await _connection.close()
