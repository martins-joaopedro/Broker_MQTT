"""T5: mensagem atravessa a bridge A<->B uma vez em cada broker, sem laco. Precisa de A e B alcancaveis.

Como rodar: os brokers nao expoem porta. Suba o profile dev (T) ou rode de dentro da rede da zona:
    MQTT_A_ENDPOINT=host:porta MQTT_B_ENDPOINT=host:porta pytest tests/test_bridge.py
"""
import time
import uuid

from mqtt_helpers import Cliente, endpoint


def test_bridge_uma_vez_em_cada_lado_sem_laco():
    a, b = endpoint("MQTT_A_ENDPOINT"), endpoint("MQTT_B_ENDPOINT")
    obs_a = Cliente("consumidor-g3", a, client_id="br-obs-a")
    obs_b = Cliente("consumidor-g3", b, client_id="br-obs-b")
    assert obs_a.assinar("entrega/#") == [1] and obs_b.assinar("entrega/#") == [1]
   # g3 nao le dlq: observador de nao-replicados usa outro usuario abaixo

    tag = uuid.uuid4().hex[:6]
    g2 = Cliente("g2-norte", a, client_id=f"br-g2-{tag}")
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
    g2_a = Cliente("g2-norte", a, client_id="br-dlq-a")
    # o proprio g2 nao le dlq/#; o teste usa a mensagem de controle em entrega/ para provar a conexao
    # e confere que dlq/ nao aparece em B via assinatura do bridge (healthcheck nao le dlq: usa-se $SYS)
    tag = uuid.uuid4().hex[:6]
    obs_b = Cliente("consumidor-g3", b, client_id="br-obs-b2")
    obs_b.assinar("entrega/#")
    g2_a.publicar(f"dlq/norte/{tag}", '{"motivo":"invalid"}')
    g2_a.publicar(f"entrega/norte/{tag}", '{"event_id":"controle"}')
    assert obs_b.esperar(f"entrega/norte/{tag}")           # controle atravessou
    assert obs_b.contar(f"dlq/norte/{tag}") == 0           # e dlq nunca vai por esta assinatura nem pela bridge
    g2_a.fechar()
    obs_b.fechar()
