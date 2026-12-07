"""T5: mensagem atravessa a bridge A<->B uma vez em cada broker, sem laco. Precisa de A e B alcancaveis.

    MQTT_A_ENDPOINT=127.0.0.1:1883 MQTT_B_ENDPOINT=127.0.0.1:1884 pytest tests/test_bridge.py
"""
import time
import uuid

from aaaaa.tests.mqtt_helpers import Cliente, endpoint


def test_bridge_uma_vez_em_cada_lado_sem_laco():
    a, b = endpoint("MQTT_A_ENDPOINT"), endpoint("MQTT_B_ENDPOINT")
    obs_a = Cliente(a, client_id="br-obs-a")
    obs_b = Cliente(b, client_id="br-obs-b")
    assert obs_a.assinar("entrega/#") == [1] and obs_b.assinar("entrega/#") == [1]

    tag = uuid.uuid4().hex[:6]
    g2 = Cliente(a, client_id=f"br-g2-{tag}")
    g2.publicar(f"entrega/norte/{tag}", '{"event_id":"bridge"}')

    assert obs_a.esperar(f"entrega/norte/{tag}")
    assert obs_b.esperar(f"entrega/norte/{tag}")          # atravessou
    time.sleep(3)                                          # se houver laco, as copias aparecem aqui
    assert obs_a.contar(f"entrega/norte/{tag}") == 1
    assert obs_b.contar(f"entrega/norte/{tag}") == 1
    for c in (obs_a, obs_b, g2):
        c.fechar()


def test_topico_fora_da_bridge_fica_so_em_a():
    a, b = endpoint("MQTT_A_ENDPOINT"), endpoint("MQTT_B_ENDPOINT")
    tag = uuid.uuid4().hex[:6]
    obs_b = Cliente(b, client_id=f"br-obs-b2-{tag}")
    assert obs_b.assinar("dlq/#") == [1] and obs_b.assinar("entrega/#") == [1]   # sem ACL: o B pode ver tudo
    g2_a = Cliente(a, client_id=f"br-dlq-a-{tag}")
    g2_a.publicar(f"dlq/norte/{tag}", '{"motivo":"invalid"}')                    # fora da lista da bridge
    g2_a.publicar(f"entrega/norte/{tag}", '{"event_id":"controle"}')             # dentro da lista
    assert obs_b.esperar(f"entrega/norte/{tag}")           # controle atravessou: a bridge esta de pe
    time.sleep(1)
    assert obs_b.contar(f"dlq/norte/{tag}") == 0           # e o dlq/ ficou so no A
    g2_a.fechar()
    obs_b.fechar()
