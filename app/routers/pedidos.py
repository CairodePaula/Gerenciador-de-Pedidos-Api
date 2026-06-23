from fastapi import APIRouter, Depends, HTTPException, status

from .. import repository
from ..database import (
    get_confirmacoes_collection,
    get_outbox_collection,
    get_pedidos_collection,
)
from ..models import PedidoCreate

router = APIRouter(prefix="/pedidos", tags=["Pedidos"])


def _serializar_pedido(doc: dict) -> dict:
    doc = dict(doc)
    doc["id"] = doc.pop("_id")
    return doc


def _serializar_evento(doc: dict) -> dict:
    doc = dict(doc)
    doc["id"] = doc.pop("_id")
    return doc


@router.post("", status_code=status.HTTP_201_CREATED, summary="Cadastrar um novo pedido")
async def cadastrar_pedido(
    dados: PedidoCreate,
    pedidos_col=Depends(get_pedidos_collection),
    outbox_col=Depends(get_outbox_collection),
):
    """
    Cadastra um novo pedido com status inicial PENDENTE.

    O evento de criação é gravado na tabela de outbox e publicado de forma
    assíncrona no RabbitMQ e no Kafka por um worker em background — a
    resposta deste endpoint não depende dos brokers estarem disponíveis.
    """
    pedido = await repository.criar_pedido(pedidos_col, outbox_col, dados)
    return _serializar_pedido(pedido)


@router.get("", summary="Listar todos os pedidos")
async def listar_pedidos(pedidos_col=Depends(get_pedidos_collection)):
    pedidos = await repository.listar_pedidos(pedidos_col)
    return [_serializar_pedido(p) for p in pedidos]


@router.get("/{pedido_id}", summary="Buscar um pedido específico")
async def buscar_pedido(pedido_id: str, pedidos_col=Depends(get_pedidos_collection)):
    pedido = await repository.buscar_pedido(pedidos_col, pedido_id)
    if pedido is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado.")
    return _serializar_pedido(pedido)


@router.get(
    "/{pedido_id}/eventos",
    summary="Rastrear o ciclo de vida dos eventos de um pedido",
)
async def eventos_do_pedido(
    pedido_id: str,
    outbox_col=Depends(get_outbox_collection),
    confirmacoes_col=Depends(get_confirmacoes_collection),
):
    """
    Mostra a trilha completa de um pedido: o(s) evento(s) gravados no
    outbox (e se já foram ENVIADOS para os brokers) e as confirmações de
    recebimento registradas pelo serviço consumidor externo (simulando um
    sistema de terceiros reagindo ao evento via RabbitMQ/Kafka).
    """
    eventos, confirmacoes = await repository.listar_eventos_do_pedido(
        outbox_col, confirmacoes_col, pedido_id
    )
    return {
        "outbox": [_serializar_evento(e) for e in eventos],
        "confirmacoes_sistemas_externos": [_serializar_evento(c) for c in confirmacoes],
    }
