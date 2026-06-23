"""
Serviço independente que simula um SISTEMA EXTERNO consumindo os eventos
publicados pela API de pedidos.

Ele roda em um container separado (ver consumer/Dockerfile e
docker-compose.yml) e faz duas coisas em paralelo:

  1. Consome a fila "pedidos.criados" no RabbitMQ.
  2. Consome o tópico "pedidos-criados" no Kafka.

Para cada mensagem recebida, grava uma "confirmação" na coleção
`confirmacoes_externas` do MongoDB, identificando a origem (RABBITMQ ou
KAFKA). Isso permite comprovar, de ponta a ponta, que os eventos
publicados pela API realmente chegam aos sistemas externos — e não
apenas que a API "tentou publicar algo". A trilha completa pode ser
consultada pela própria API em GET /pedidos/{id}/eventos.
"""
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import aio_pika
import motor.motor_asyncio
from aiokafka import AIOKafkaConsumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
logger = logging.getLogger("consumidor-externo")

MONGO_URL = os.getenv("MONGO_URL", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "pedidos_db")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
FILA_PEDIDOS_CRIADOS = os.getenv("RABBITMQ_QUEUE", "pedidos.criados")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPICO_PEDIDOS_CRIADOS = os.getenv("KAFKA_TOPIC", "pedidos-criados")

_cliente_mongo = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URL)
_confirmacoes = _cliente_mongo[MONGO_DB]["confirmacoes_externas"]


async def registrar_confirmacao(origem: str, payload: dict) -> None:
    await _confirmacoes.insert_one(
        {
            "pedido_id": payload.get("pedido_id"),
            "origem": origem,
            "payload": payload,
            "recebido_em": datetime.now(timezone.utc),
        }
    )
    logger.info("[%s] Confirmação registrada para o pedido %s", origem, payload.get("pedido_id"))


async def consumir_rabbitmq() -> None:
    while True:
        try:
            conexao = await aio_pika.connect_robust(RABBITMQ_URL)
            async with conexao:
                canal = await conexao.channel()
                fila = await canal.declare_queue(FILA_PEDIDOS_CRIADOS, durable=True)
                logger.info("Aguardando mensagens na fila '%s' (RabbitMQ)...", FILA_PEDIDOS_CRIADOS)
                async with fila.iterator() as mensagens:
                    async for mensagem in mensagens:
                        async with mensagem.process():
                            payload = json.loads(mensagem.body.decode("utf-8"))
                            await registrar_confirmacao("RABBITMQ", payload)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Conexão com RabbitMQ falhou (%s). Tentando novamente em 5s...", exc)
            await asyncio.sleep(5)


async def consumir_kafka() -> None:
    while True:
        consumidor = AIOKafkaConsumer(
            TOPICO_PEDIDOS_CRIADOS,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id="sistema-externo-grupo",
            auto_offset_reset="earliest",
        )
        try:
            await consumidor.start()
            logger.info("Aguardando mensagens no tópico '%s' (Kafka)...", TOPICO_PEDIDOS_CRIADOS)
            async for mensagem in consumidor:
                payload = json.loads(mensagem.value.decode("utf-8"))
                await registrar_confirmacao("KAFKA", payload)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Conexão com Kafka falhou (%s). Tentando novamente em 5s...", exc)
            await asyncio.sleep(5)
        finally:
            await consumidor.stop()


async def main() -> None:
    logger.info("Iniciando consumidor externo simulado...")
    await asyncio.gather(consumir_rabbitmq(), consumir_kafka())


if __name__ == "__main__":
    asyncio.run(main())
