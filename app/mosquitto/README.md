# Mosquitto A/B (parte do I)

Um par por zona (norte, sul, centro). **Os mesmos arquivos servem as 3 zonas.**
Os brokers são **anônimos**: sem usuário, senha ou ACL. Qualquer cliente pode publicar e assinar.

| Arquivo | O que é |
| --- | --- |
| `a/mosquitto.conf`, `b/mosquitto.conf` | Listener 1883, anônimo, persistência, limites de fila |
| `a/conf.d/bridge.conf` | Bridge A→B (só no A) |
| `a/Dockerfile`, `b/Dockerfile` | Copiam a configuração **para dentro** da imagem |

## Por que a configuração vai dentro da imagem

O `eclipse-mosquitto` roda como root e, ao iniciar, troca o dono de tudo em `/mosquitto`. Se a pasta do
repositório for montada com `-v` ou `volumes:`, os arquivos do host passam a pertencer a outro usuário e o
`git` deixa de conseguir gravar neles ("Permissão negada"). **Nunca monte `mosquitto/a` ou `mosquitto/b`
com `-v` / `volumes:`.** Com o `COPY` no Dockerfile o contêiner só mexe em arquivos da própria imagem.
Se mudar um `.conf`, é preciso refazer o `docker build`.

## O que o T precisa montar

- Em vez de `volumes`, use `build`:
  ```yaml
  mosquitto-a-norte:
    build: ./mosquitto/a
    volumes: [mosq-a-norte-data:/mosquitto/data]     # só o volume NOMEADO de dados
  mosquitto-b-norte:
    build: ./mosquitto/b
    volumes: [mosq-b-norte-data:/mosquitto/data]
  ```
- Dentro da rede de cada zona, o broker B precisa do alias DNS **`mosquitto-b`** (a bridge usa esse nome).
- Healthcheck: `mosquitto_sub -h localhost -i hc -t '$SYS/broker/uptime' -C 1 -W 3`.
- Suba o B antes do A (`depends_on` com `service_healthy`).

## Subir uma zona de teste

```bash
docker build -t mosq-a ./mosquitto/a
docker build -t mosq-b ./mosquitto/b
docker network create zona-teste
docker run -d --name mosq-b --network zona-teste --network-alias mosquitto-b -p 1884:1883 mosq-b
docker run -d --name mosq-a --network zona-teste --network-alias mosquitto-a -p 1883:1883 mosq-a
docker logs mosq-a 2>&1 | tail -20      # procure a conexão do bridge-a-b
# limpar:
docker rm -f mosq-a mosq-b && docker network rm zona-teste
```

## Rodar os testes

```bash
pytest                                        # offline
MQTT_TEST_ENDPOINT=127.0.0.1:1883 pytest tests/test_sessao.py                         # ao vivo
MQTT_A_ENDPOINT=127.0.0.1:1883 MQTT_B_ENDPOINT=127.0.0.1:1884 pytest tests/test_bridge.py   # T5
```

## Para a arguição

- **Persistência:** sessão e fila QoS 1 ficam em `/mosquitto/data`, mas **não são replicadas** para o B. Por isso a garantia fim a fim vem do ACK de aplicação + outbox.
- **Bridge:** `cleansession false` cria sessão persistente no B, que enfileira para a bridge enquanto o A está fora. Isso permite conferir se a fila esvaziou antes do failback manual.
- **Sem autenticação:** qualquer cliente pode publicar em `entrega/` ou assinar `city/#`. Foi uma decisão do grupo para simplificar; o contrato de filas continua valendo por convenção, não por imposição do broker.
