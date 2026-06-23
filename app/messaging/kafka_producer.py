"""
Publicação de eventos no Kafka utilizando aiokafka (cliente assíncrono).
"""
import json
import os

from aiokafka import AIOKafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPICO_PEDIDOS_CRIADOS = os.getenv("KAFKA_TOPIC", "pedidos-criados")

_producer: AIOKafkaProducer | None = None


async def _obter_producer() -> AIOKafkaProducer:
    global _producer
    if _producer is None:
        _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        await _producer.start()
    return _producer


async def publicar_pedido_criado(payload: dict) -> None:
    """Publica o evento de criação do pedido no tópico configurado."""
    producer = await _obter_producer()
    chave = payload.get("pedido_id", "")
    await producer.send_and_wait(
        TOPICO_PEDIDOS_CRIADOS,
        json.dumps(payload).encode("utf-8"),
        key=chave.encode("utf-8") if chave else None,
    )


async def fechar() -> None:
    global _producer
    if _producer is not None:
        await _producer.stop()
        _producer = None
