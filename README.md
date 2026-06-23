# API de Gerenciamento de Pedidos — E-commerce

API desenvolvida em **FastAPI** para cadastro e consulta de pedidos, com
persistência em **MongoDB** e propagação de eventos para sistemas externos
via **RabbitMQ** e **Kafka**.

## Por que esse projeto não é "mais um CRUD com fila"

A forma mais óbvia (e mais comum) de resolver esse exercício é publicar a
mensagem no RabbitMQ/Kafka *dentro* do próprio endpoint de cadastro. O
problema dessa abordagem: se o broker estiver fora do ar no momento exato
do cadastro, o pedido é perdido ou a API quebra — acoplando a
disponibilidade do cadastro à disponibilidade dos brokers.

Este projeto usa o **padrão Outbox**:

1. Ao cadastrar um pedido, a API grava **no mesmo fluxo de escrita** o
   pedido em si e um evento `PEDIDO_CRIADO` com status `PENDENTE` em uma
   coleção de outbox no MongoDB.
2. Um **worker assíncrono** (`app/workers/outbox_dispatcher.py`), rodando
   em background dentro do próprio processo da API, varre essa coleção e
   só então publica no RabbitMQ e no Kafka — marcando o evento como
   `ENVIADO` apenas se ambas as publicações tiverem sucesso. Se falhar,
   tenta de novo no próximo ciclo (3s).
3. Um **serviço consumidor separado** (`consumer/consumer.py`, container
   próprio) simula um sistema externo: ele de fato consome a fila do
   RabbitMQ e o tópico do Kafka e grava uma confirmação de recebimento no
   MongoDB. Isso prova, de ponta a ponta, que a mensagem não só foi
   publicada como **foi efetivamente recebida** por outro sistema.
4. O endpoint `GET /pedidos/{id}/eventos` expõe essa trilha completa:
   o status do outbox (pendente/enviado) e as confirmações recebidas de
   cada broker — útil para defender o projeto em uma apresentação,
   mostrando o fluxo assíncrono "ao vivo".

## Arquitetura

```
Cliente HTTP
     │
     ▼
 FastAPI  ──insere──▶  MongoDB (pedidos + outbox_events)
     │                        │
     │                        ▼
     │              Outbox Dispatcher (worker async)
     │                        │
     │              ┌─────────┴─────────┐
     │              ▼                   ▼
     │          RabbitMQ              Kafka
     │         (fila pedidos.criados) (tópico pedidos-criados)
     │              │                   │
     │              └─────────┬─────────┘
     │                        ▼
     │            Consumer externo (container separado)
     │                        │
     │                        ▼
     └────────────▶  MongoDB (confirmacoes_externas)
```

## Endpoints

| Método | Rota                          | Descrição                                              |
|--------|-------------------------------|---------------------------------------------------------|
| POST   | `/pedidos`                    | Cadastra um pedido (status inicial `PENDENTE`)          |
| GET    | `/pedidos`                    | Lista todos os pedidos                                  |
| GET    | `/pedidos/{id}`               | Busca um pedido específico                              |
| GET    | `/pedidos/{id}/eventos`       | Mostra a trilha de eventos (outbox + confirmações)      |
| GET    | `/health`                     | Health check                                            |

Documentação interativa (Swagger): `http://localhost:8000/docs`

### Exemplo de cadastro

```bash
curl -X POST http://localhost:8000/pedidos \
  -H "Content-Type: application/json" \
  -d '{"cliente": "Maria Silva", "produto": "Notebook Gamer", "quantidade": 2}'
```

Resposta:

```json
{
  "id": "3f2c1b9e-...",
  "cliente": "Maria Silva",
  "produto": "Notebook Gamer",
  "quantidade": 2,
  "status": "PENDENTE",
  "criado_em": "2026-06-22T12:00:00Z"
}
```

Depois, consulte a trilha do evento:

```bash
curl http://localhost:8000/pedidos/3f2c1b9e-.../eventos
```

## Como executar (um único comando)

Requer Docker e Docker Compose instalados.

```bash
docker compose up --build
```

Isso sobe, na ordem correta (com healthcheck): MongoDB, RabbitMQ,
Zookeeper, Kafka, a API e o serviço consumidor externo.

- API: http://localhost:8000/docs
- Painel do RabbitMQ: http://localhost:15672 (usuário/senha: `guest`/`guest`)

Para derrubar tudo:

```bash
docker compose down -v
```

## Como rodar os testes automatizados

Os testes **não exigem Docker nem nenhuma infraestrutura rodando** — o
MongoDB é substituído por um banco em memória (`mongomock-motor`) via
injeção de dependência do FastAPI, e o ciclo de vida (`lifespan`) que
abriria conexão com RabbitMQ/Kafka não é disparado no cliente de testes.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest -v
```

Os testes cobrem:

- cadastro de pedido (status `PENDENTE`, geração de id único, validação
  de payload inválido);
- listagem de pedidos (vazia e com múltiplos registros);
- busca de pedido por id (encontrado e não encontrado);
- geração do evento correspondente na coleção de outbox a cada cadastro
  (mecanismo que alimenta RabbitMQ/Kafka).

## Estrutura do projeto

```
pedidos-api/
├── app/
│   ├── main.py                 # Aplicação FastAPI + lifespan
│   ├── database.py              # Conexão MongoDB + dependências
│   ├── models.py                 # Schemas Pydantic
│   ├── repository.py             # Acesso a dados (pedidos + outbox)
│   ├── messaging/
│   │   ├── rabbitmq.py            # Publisher RabbitMQ (aio-pika)
│   │   └── kafka_producer.py      # Publisher Kafka (aiokafka)
│   ├── workers/
│   │   └── outbox_dispatcher.py   # Worker que publica eventos pendentes
│   └── routers/
│       └── pedidos.py              # Endpoints REST
├── consumer/
│   ├── consumer.py               # "Sistema externo" simulado
│   ├── Dockerfile
│   └── requirements.txt
├── tests/
│   ├── conftest.py
│   └── test_pedidos.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
└── pytest.ini
```

## Variáveis de ambiente (já configuradas no docker-compose)

| Variável                  | Padrão                              |
|----------------------------|--------------------------------------|
| `MONGO_URL`                | `mongodb://mongodb:27017`            |
| `MONGO_DB`                 | `pedidos_db`                         |
| `RABBITMQ_URL`             | `amqp://guest:guest@rabbitmq:5672/`  |
| `RABBITMQ_QUEUE`           | `pedidos.criados`                    |
| `KAFKA_BOOTSTRAP_SERVERS`  | `kafka:9092`                         |
| `KAFKA_TOPIC`              | `pedidos-criados`                    |



```
## Projeto Acadêmico

Projeto desenvolvido para a disciplina **Banco de Dados Não Relacionais** do curso de Engenharia de Software.

```