"""
Worker em background responsável por ler a coleção de outbox e publicar
os eventos pendentes no RabbitMQ e no Kafka.

Por que isso existe (e não publicar direto na rota POST /pedidos):

1. Confiabilidade: se o RabbitMQ ou o Kafka estiverem temporariamente
   indisponíveis, o cadastro do pedido continua funcionando normalmente.
   O evento fica marcado como PENDENTE no banco e é reenviado
   automaticamente no próximo ciclo do worker.
2. Consistência: a gravação do pedido e a gravação do evento de outbox
   acontecem como parte do mesmo fluxo de escrita no MongoDB, então nunca
   existe pedido sem evento correspondente (ou vice-versa).
3. Observabilidade: como cada evento tem status (PENDENTE/ENVIADO) e
   timestamps, é possível auditar exatamente quando cada pedido foi
   efetivamente propagado para os sistemas externos
   (ver endpoint GET /pedidos/{id}/eventos).
"""
import asyncio
import logging
from datetime import datetime, timezone

from ..database import outbox_collection
from ..messaging import kafka_producer, rabbitmq

logger = logging.getLogger("outbox_dispatcher")


async def processar_eventos_pendentes() -> None:
    cursor = outbox_collection.find({"status": "PENDENTE"})
    async for evento in cursor:
        try:
            await rabbitmq.publicar_pedido_criado(evento["payload"])
            await kafka_producer.publicar_pedido_criado(evento["payload"])
            await outbox_collection.update_one(
                {"_id": evento["_id"]},
                {"$set": {"status": "ENVIADO", "enviado_em": datetime.now(timezone.utc)}},
            )
            logger.info("Evento %s do pedido %s publicado com sucesso.", evento["_id"], evento["pedido_id"])
        except Exception as exc:  # noqa: BLE001 - queremos logar e tentar de novo depois
            logger.warning(
                "Falha ao publicar evento %s (pedido %s): %s. Será reprocessado no próximo ciclo.",
                evento["_id"],
                evento["pedido_id"],
                exc,
            )


async def loop_dispatcher(intervalo_segundos: float = 3.0) -> None:
    logger.info("Outbox dispatcher iniciado (intervalo de %ss).", intervalo_segundos)
    while True:
        await processar_eventos_pendentes()
        await asyncio.sleep(intervalo_segundos)
