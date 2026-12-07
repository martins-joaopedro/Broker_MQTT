# Contrato de filas do G2 (Ingestion Broker)

Este documento é o contrato entre o G2 e quem produz ou consome mensagens: sensores, G3, G7, G8 e atuadores.
O serviço `app/` segue exatamente o que está aqui. Os brokers são anônimos (sem ACL), então o contrato vale por convenção.

## 1. Convenções

| Item | Regra |
| --- | --- |
| Zona nos tópicos | `norte`, `sul` ou `centro` (nome curto). **Não** é o `zone_id` do payload |
| `zone_id` no payload | Fica como no contrato do projeto (ex.: `zona-norte-jf`) e o G2 **não altera** o payload |
| Endereço | Sempre o proxy da zona: `mqtt-<zona>:1883`. Nunca o Mosquitto A ou B direto |
| Autenticação | Nenhuma: `allow_anonymous true`, sem ACL. Qualquer cliente pode publicar e assinar |
| QoS | 1 em todas as filas |
| Sessão | Consumidores usam `client_id` fixo e `clean_session=False` |
| Garantia | Entrega **at-least-once**: pode haver duplicata, o consumidor deduplica por `event_id` |

## 2. Filas (tópicos)

| Fila (tópico) | QoS | Publica | Assina | Conteúdo |
| --- | --- | --- | --- | --- |
| `city/{zona}/telemetry/{metric_type}` | 1 | produtor | G2 | evento do contrato |
| `city/{zona}/alerts/critical` | 1 | produtor | G2 | evento com `status` `CRITICAL_ALERT` |
| `ack/{zona}/{sensor_id}` | 1 | G2 | produtor daquele sensor | `{event_id, status, reason}` |
| `entrega/{zona}/{metric_type}` | 1 | G2 | consumidores | evento do contrato, sem envelope |
| `city/{zona}/actuators/{id}` | 1 | consumidor-g7 | atuador | comando `{command_id, action, ts}` |
| `city/{zona}/actuators/{id}/ack` | 1 | atuador | consumidor-g7 | `{command_id, state}` |
| `city/{zona}/status/{sensor_id}` | 1, retain | sensor (Last Will) | consumidores | texto `online` ou `offline` |
| `dlq/{zona}/{motivo}` | 1 | G2 | operação | evento original, motivo (`invalid`, `duplicate` ou `dropped`) e hora |

Regras:

1. **Entrada só em `city/`, saída só em `entrega/`.** O G2 nunca republica em `city/`, então não existe laço.
2. **Um evento, um tópico de entrada.** O sensor publica em `alerts/critical` se o `status` é `CRITICAL_ALERT`,
   senão em `telemetry/{metric_type}`. Nunca nos dois.
3. **O G2 assina filtros específicos** da própria zona: `city/{zona}/telemetry/+` e `city/{zona}/alerts/critical`.
   Nunca `city/#`.
4. O tópico de saída é `entrega/{zona}/{metric_type}`, com a zona **do G2 que entregou** (não a do payload).
5. `sensor_id` e `metric_type` viram parte de tópicos, então não podem conter `/`, `+` nem `#`. Fora disso o evento é `REJECTED`.
6. O `event_id` é criado **uma vez** pelo produtor e **nunca muda** em reenvios.
7. O `vector_clock` atravessa o G2 sem alteração.
8. Duplicados no dead-letter têm taxa limitada, para não inundar a fila.

## 3. Formatos

**Evento** (`city/...` e `entrega/...`, igual ao contrato unificado do projeto):

```json
{
  "event_id": "evt-1787002741-norte1-14",
  "sensor_id": "sensor-rio-norte-1",
  "zone_id": "zona-norte-jf",
  "metric_type": "river_level_cm",
  "value": 220.5,
  "unit": "cm",
  "timestamp": 1787002741893,
  "status": "CRITICAL_ALERT",
  "vector_clock": {"fog_node_norte": 14}
}
```

Obrigatórios: `event_id`, `sensor_id`, `zone_id`, `metric_type`, `value`, `unit`, `timestamp`, `status`.
`status` ∈ `NORMAL`, `WARNING`, `CRITICAL_ALERT`.

**ACK** (`ack/{zona}/{sensor_id}`):

```json
{"event_id": "evt-1787002741-norte1-14", "status": "DELIVERED", "reason": null}
```

| `status` | Quando o G2 emite | O que o produtor faz |
| --- | --- | --- |
| `DELIVERED` | O evento foi publicado em `entrega/` **e** o PUBACK chegou | Marca como confirmado |
| `DUPLICATE` | O `event_id` já tinha sido entregue (o ACK anterior se perdeu) | Marca como confirmado |
| `REJECTED` | O evento não respeita o contrato; `reason` diz por quê | Estado final com o motivo. Não reenvia |

Se o payload nem permite saber o `sensor_id` (JSON quebrado), não há para quem responder: só entra nos contadores.

**Comando e confirmação do atuador:**

```json
{"command_id": "cmd-1", "action": "SIRENE_ON", "ts": 1787002745000}
{"command_id": "cmd-1", "state": "EXECUTED"}
```

## 4. Quando NÃO há ACK (o produtor deve reenviar)

| Situação | Por quê |
| --- | --- |
| Fila do G2 cheia | O evento foi descartado (ou expulso por um crítico). O id é liberado |
| G2 desligando | O G2 para de aceitar e esvazia o que já tinha |
| Publicação em `entrega/` falhando | O evento fica pendente. O ACK sai quando a entrega funcionar |
| O G2 recebeu o mesmo `event_id` enquanto o original ainda está pendente | O ACK do original (`DELIVERED`) cobre os dois |

Regra do produtor: **sem ACK dentro do prazo, reenvia o mesmo `event_id` com backoff.** O `ACK` significa
"entregue ao barramento de saída" (decisão 10 do plano), não "o consumidor processou".

## 5. Estados de um `event_id` no G2

```
 (novo) --aceito--> PENDENTE --PUBACK de entrega/--> ENTREGUE
                      |  ^
      publicação falha|  |devolvido à fila (com backoff)
                      v  |
                    (volta para PENDENTE)

 PENDENTE --expulso por CRITICAL (fila cheia)--> (esquecido: o produtor reenvia)
```

- Repetição de `ENTREGUE` → ACK `DUPLICATE` na hora.
- Repetição de `PENDENTE` → nada agora; o ACK `DELIVERED` do original sai quando ele for entregue.
- Os ids `ENTREGUE` ficam numa janela de `MAX_VISTOS` (padrão 10 000). Depois disso o G2 esquece e uma repetição muito
  antiga seria entregue de novo, por isso o consumidor também deduplica.

## 6. Sequências

**Caminho feliz**

```
sensor ──city/norte/telemetry/river_level_cm──▶ G2
G2 ──entrega/norte/river_level_cm (QoS 1)──▶ consumidores
G2 ◀── PUBACK
G2 ──ack/norte/sensor-rio-norte-1 {DELIVERED}──▶ sensor
```

**ACK perdido** (o sensor reenvia o mesmo `event_id`)

```
sensor ──evt-7──▶ G2 ... entrega ... ACK DELIVERED  (perdido no caminho)
sensor ──evt-7 (reenvio)──▶ G2: ENTREGUE ──▶ ACK DUPLICATE   (não entrega de novo)
```

**Mosquitto A cai** (failover pelo proxy)

```
A cai ─▶ o proxy leva as conexões novas para o B
sessão persistente de A NÃO existe em B ─▶ G2 reassina os filtros ao reconectar
sensores sem ACK ─▶ reenviam os pendentes pelo proxy (agora via B)
consumidores ignoram repetições pelo event_id
```

**Fila cheia**

```
fila cheia + chega NORMAL    ─▶ descartado, sem ACK (o produtor reenvia)
fila cheia + chega CRITICAL  ─▶ expulsa o NORMAL mais antigo (id liberado) e entra
```

## 7. Garantias e limites

- **At-least-once:** nenhum evento aceito se perde enquanto o produtor guardar o outbox até receber ACK.
- **Duplicatas são possíveis** em `entrega/` (PUBACK perdido, reenvio do produtor). Consumidores deduplicam por `event_id`.
- **O estado do G2 está em memória.** Se o G2 reiniciar, esquece `PENDENTE` e `ENTREGUE`: o que estava sem ACK é
  reenviado e o consumidor ignora o que já viu.
- **Ordem:** prioridade (CRITICAL, WARNING, NORMAL), FIFO dentro da prioridade. Não há ordem global entre sensores.
- **A persistência do Mosquitto não é replicada entre A e B.** A garantia fim a fim vem do ACK de aplicação, não do QoS.

## 8. Sem autenticação nem ACL

Os brokers aceitam conexões anônimas e não restringem tópicos. Isso significa que nada impede um cliente de
publicar em `entrega/` ou de assinar `city/#`: quem respeita o contrato são os próprios módulos (cada papel usa só
as filas da seção 2). Os nomes de papel (`sensor-<id>`, `g2-<zona>`, `consumidor-g3`...) servem só como `client_id`.

A bridge A↔B replica apenas `city/+/alerts/critical`, `entrega/#` e `ack/#`.

## 9. Variáveis de ambiente do G2

| Variável | Padrão | Para quê |
| --- | --- | --- |
| `ZONE_ID` | `centro` | Zona do G2 (`norte`, `sul`, `centro`) |
| `NODE_ID` | `g2-<zona>` | `client_id` MQTT (fixo) |
| `MQTT_HOST` / `MQTT_PORT` | `mqtt-<zona>` / `1883` | Proxy da zona |
| `MQTT_KEEPALIVE` | `15` | Detecta queda do broker em segundos |
| `MAX_FILA` | `1000` | Capacidade da fila |
| `MAX_VISTOS` | `10000` | Janela de ids `ENTREGUE` |
| `DELIVERY_DELAY` | `0.5` | Pausa entre entregas |
| `BACKOFF_MIN` / `BACKOFF_MAX` | `0.5` / `8` | Espera entre tentativas quando a publicação falha |
| `SHUTDOWN_TIMEOUT` | `8` | Tempo para esvaziar a fila no SIGTERM (menor que o `stop_grace_period`) |
