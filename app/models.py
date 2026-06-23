from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class StatusPedido(str, Enum):
    PENDENTE = "PENDENTE"
    PROCESSANDO = "PROCESSANDO"
    CONCLUIDO = "CONCLUIDO"
    CANCELADO = "CANCELADO"


class PedidoCreate(BaseModel):
    cliente: str = Field(..., min_length=1, examples=["Maria Silva"])
    produto: str = Field(..., min_length=1, examples=["Notebook Gamer"])
    quantidade: int = Field(..., gt=0, examples=[2])


class PedidoResponse(BaseModel):
    id: str
    cliente: str
    produto: str
    quantidade: int
    status: StatusPedido
    criado_em: datetime


class EventoResponse(BaseModel):
    id: str
    pedido_id: str
    origem: Optional[str] = None
    tipo_evento: Optional[str] = None
    status: Optional[str] = None
    payload: Optional[dict[str, Any]] = None
    criado_em: Optional[datetime] = None
    enviado_em: Optional[datetime] = None
    recebido_em: Optional[datetime] = None
