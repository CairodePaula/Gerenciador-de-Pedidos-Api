"""
Testes automatizados da API de pedidos.

Cobrem, no mínimo:
  - cadastro de pedidos (caminho feliz, status inicial PENDENTE,
    geração de id único, validação de dados);
  - listagem de pedidos;
  - registro do evento correspondente na coleção de outbox a cada
    cadastro, que é o mecanismo responsável por alimentar RabbitMQ/Kafka.
"""


async def test_cadastrar_pedido_retorna_201_e_status_pendente(client):
    resposta = await client.post(
        "/pedidos",
        json={"cliente": "Maria Silva", "produto": "Notebook Gamer", "quantidade": 2},
    )

    assert resposta.status_code == 201
    corpo = resposta.json()
    assert corpo["cliente"] == "Maria Silva"
    assert corpo["produto"] == "Notebook Gamer"
    assert corpo["quantidade"] == 2
    assert corpo["status"] == "PENDENTE"
    assert "id" in corpo and len(corpo["id"]) > 0


async def test_cada_pedido_recebe_identificador_unico(client):
    resposta_1 = await client.post(
        "/pedidos", json={"cliente": "Ana", "produto": "Mouse", "quantidade": 1}
    )
    resposta_2 = await client.post(
        "/pedidos", json={"cliente": "Bruno", "produto": "Teclado", "quantidade": 1}
    )

    id_1 = resposta_1.json()["id"]
    id_2 = resposta_2.json()["id"]
    assert id_1 != id_2


async def test_cadastro_com_quantidade_invalida_e_rejeitado(client):
    resposta = await client.post(
        "/pedidos", json={"cliente": "Carlos", "produto": "Monitor", "quantidade": 0}
    )
    assert resposta.status_code == 422


async def test_cadastro_sem_campos_obrigatorios_e_rejeitado(client):
    resposta = await client.post("/pedidos", json={"cliente": "Carlos"})
    assert resposta.status_code == 422


async def test_listar_pedidos_retorna_todos_os_cadastrados(client):
    await client.post(
        "/pedidos", json={"cliente": "João Souza", "produto": "Headset", "quantidade": 1}
    )
    await client.post(
        "/pedidos", json={"cliente": "Paula Lima", "produto": "Webcam", "quantidade": 3}
    )

    resposta = await client.get("/pedidos")

    assert resposta.status_code == 200
    pedidos = resposta.json()
    assert len(pedidos) == 2
    clientes = {p["cliente"] for p in pedidos}
    assert clientes == {"João Souza", "Paula Lima"}
    assert all(p["status"] == "PENDENTE" for p in pedidos)


async def test_listar_pedidos_vazio_quando_nao_ha_cadastro(client):
    resposta = await client.get("/pedidos")
    assert resposta.status_code == 200
    assert resposta.json() == []


async def test_buscar_pedido_por_id(client):
    criado = await client.post(
        "/pedidos", json={"cliente": "Fernanda", "produto": "SSD", "quantidade": 1}
    )
    pedido_id = criado.json()["id"]

    resposta = await client.get(f"/pedidos/{pedido_id}")

    assert resposta.status_code == 200
    assert resposta.json()["id"] == pedido_id


async def test_buscar_pedido_inexistente_retorna_404(client):
    resposta = await client.get("/pedidos/id-que-nao-existe")
    assert resposta.status_code == 404


async def test_cadastro_gera_evento_pendente_no_outbox(client, banco_em_memoria):
    criado = await client.post(
        "/pedidos", json={"cliente": "Lucas", "produto": "Placa de Vídeo", "quantidade": 1}
    )
    pedido_id = criado.json()["id"]

    resposta = await client.get(f"/pedidos/{pedido_id}/eventos")

    assert resposta.status_code == 200
    eventos = resposta.json()["outbox"]
    assert len(eventos) == 1
    assert eventos[0]["pedido_id"] == pedido_id
    assert eventos[0]["tipo_evento"] == "PEDIDO_CRIADO"
    assert eventos[0]["status"] == "PENDENTE"
    assert eventos[0]["payload"]["cliente"] == "Lucas"
