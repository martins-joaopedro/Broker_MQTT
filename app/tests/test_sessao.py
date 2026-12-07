"""T10 (lado consumidor): sessao persistente entrega o que ficou pendente. Precisa de broker."""
import json
import time
import uuid

from aaaaa.tests.mqtt_helpers import Cliente, endpoint


def test_consumidor_recebe_pendente_ao_voltar():
    ep = endpoint()
    cid = f"consumidor-g3-teste-{uuid.uuid4().hex[:6]}"   # fixo dentro do teste, unico entre execucoes
    topico = "entrega/norte/river_level_cm"

    c1 = Cliente(ep, client_id=cid, clean=False)
    assert c1.conectado
    assert c1.assinar("entrega/#") == [1]
    c1.fechar()                                            # consumidor "cai"

    evento = {"event_id": f"evt-sessao-{uuid.uuid4().hex[:6]}", "status": "NORMAL"}
    g2 = Cliente(ep, client_id=f"g2-teste-{uuid.uuid4().hex[:6]}")
    g2.publicar(topico, json.dumps(evento))                # publicado enquanto ele esta fora
    g2.fechar()
    time.sleep(0.5)

    c2 = Cliente(ep, client_id=cid, clean=False)           # volta com o MESMO client_id
    assert c2.sessao_antiga is True                        # o broker lembrou da sessao
    recebidas = c2.esperar(topico)
    assert evento["event_id"] in recebidas[0]
    c2.fechar()


def test_client_id_diferente_nao_recebe_pendente():
    """Contraste: sem o client_id fixo a sessao e outra e nada pendente chega."""
    ep = endpoint()
    c = Cliente(ep, client_id=f"outro-{uuid.uuid4().hex[:6]}", clean=False)
    assert c.sessao_antiga is False
    c.fechar()


def test_cliente_sem_client_id_e_aceito():
    """allow_zero_length_clientid true: mosquitto_pub/sub sem -i funcionam."""
    c = Cliente(endpoint())
    assert c.conectado
    c.fechar()
