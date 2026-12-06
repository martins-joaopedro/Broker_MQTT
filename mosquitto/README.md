# Mosquitto A/B (parte do I)

Um par por zona (norte, sul, centro). **Os mesmos arquivos servem as 3 zonas.**

| Arquivo | O que é |
| --- | --- |
| `a/mosquitto.conf`, `b/mosquitto.conf` | Listener 1883, auth, ACL, persistência, limites de fila |
| `a/conf.d/bridge.conf.tpl` | Bridge A→B (só no A). O `bridge.conf` real é gerado |
| `gerar_credenciais.py` | Gera `acl`, `passwd`, `bridge.conf` e `credenciais.env` |

## Gerar credenciais

```bash
python mosquitto/gerar_credenciais.py          # senhas aleatórias (credenciais.env fica fora do git)
python mosquitto/gerar_credenciais.py --dev    # senha = nome do usuário (só laboratório)
```

## O que o T precisa montar

- `mosquitto/a/{mosquitto.conf,acl,passwd}` → `/mosquitto/config/`, e `mosquitto/a/conf.d/` → `/mosquitto/config/conf.d/` (só no A).
- Volume nomeado em `/mosquitto/data` em cada broker.
- Dentro da rede de cada zona, o broker B precisa do alias DNS **`mosquitto-b`** (a bridge usa esse nome).
- Imagem `eclipse-mosquitto:2.0`.
- Healthcheck: `mosquitto_sub -h localhost -u healthcheck -P <senha> -t '$SYS/broker/uptime' -C 1 -W 3`.

## Rodar os testes

```bash
pytest                                        # offline: política de ACL + lógica do consumidor
MQTT_TEST_ENDPOINT=127.0.0.1:1883 pytest tests/test_acl.py tests/test_sessao.py      # ao vivo, via proxy
MQTT_A_ENDPOINT=... MQTT_B_ENDPOINT=... pytest tests/test_bridge.py                  # T5
```

## Para a arguição

- **ACL:** negação por padrão; `g7` pode publicar `city/+/actuators/+` mas esse filtro não casa `.../ack` (um nível a mais), então não forja confirmação.
- **MQTT 3.1.1:** PUBLISH negado recebe PUBACK e é descartado em silêncio; SUBSCRIBE negado volta com código 128.
- **Persistência:** sessão e fila QoS 1 ficam em `/mosquitto/data`, mas **não são replicadas** para o B. Por isso a garantia fim a fim vem do ACK de aplicação + outbox.
- **Bridge:** `cleansession false` cria sessão persistente no B, que enfileira para a bridge enquanto o A está fora. Isso permite conferir se a fila esvaziou antes do failback manual.
