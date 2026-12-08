# Contrato de filas do G2

*O que o broker do G2 publica, assina e replica hoje · versão de 07/12/2026 · para guardar no repositório como `docs/filas.md`*

## 1. Resumo

O G2 é o ponto de entrada de cada zona: recebe telemetria e alertas, valida, deduplica, prioriza e republica em `entrega/`, confirmando cada evento aceito com um ACK. Tudo usa MQTT em QoS 1.

## 2. Filas

| Fila (tópico) | Quem publica | Quem assina | Conteúdo | Estado |
| --- | --- | --- | --- | --- |
| `city/{zona}/telemetry/{metric_type}` | sensor ou simulador | G2 | evento do contrato | implementada |
| `city/{zona}/alerts/critical` | sensor ou simulador | G2 | evento com `status` CRITICAL\_ALERT | implementada |
| `city/{zona}/sensors/{sensor_id}/status` | sensor | consumidores | estado do sensor | só transporte; nenhum consumidor |
| `ack/{zone_id}/{sensor_id}` | G2 | o produtor daquele sensor | `{event_id, status, reason}` | implementada |
| `entrega/{zone_id}/{metric_type}` | G2 | G3, G7, G8 | evento validado, sem envelope | implementada |
| `city/{zona}/actuators/{actuator_id}` | G7 | atuador | comando | só transporte; falta quem publique |
| `city/{zona}/actuators/{actuator_id}/ack` | atuador | G7 | confirmação do comando | só transporte; falta quem publique |
| `dlq/{zone_id}/{categoria}` | G2 | operação | descartes (`invalid`, `dropped`) | implementada |

`{zona}` é o segmento que o produtor usa na entrada (veja a seção 3).

## 3. Segmento de zona nos tópicos

- **Entrada (`city/...`):** o G2 assina com curinga na zona (`city/+/telemetry/+` e `city/+/alerts/critical` no compose), então aceita o nome curto (`sul`) e o completo (`zona-sul-jf`). **Recomendado:** usar o `zone_id` completo do contrato no tópico e no evento.
- **`ack` e `entrega`:** usam o `zone_id` **do evento**. Quem publica `zone_id: zona-sul-jf` recebe o ACK em `ack/zona-sul-jf/{sensor_id}`.
- **`dlq`:** usa o `ZONE_ID` da instância do G2. Precisa ser o valor do contrato (`zona-sul-jf`), não o nome curto.

## 4. Mensagens

- **Evento:** JSON do contrato do README, com `event_id`, `sensor_id`, `zone_id`, `metric_type`, `value`, `unit`, `timestamp` e `status`; o `vector_clock`, quando existe, atravessa o G2 sem alteração.
- **ACK:** `{event_id, status, reason}`. `DELIVERED` sai depois do PUBACK da publicação em `entrega/`; `DUPLICATE` quando o id já foi entregue; há também o ACK de rejeição para evento inválido (confirmar o nome exato no `broker.py`).
- **Sem ACK** significa que o evento não foi confirmado (por exemplo, expulso com a fila cheia): o produtor reenvia com o mesmo `event_id`.

## 5. Bridge entre o broker ativo e o passivo

A conexão é aberta pelo ativo (`bridge.conf`, conexão `bridge-a-b`):

| Tópico | Sentido |
| --- | --- |
| `city/+/telemetry/#` | both |
| `city/+/alerts/critical` | both |
| `city/+/sensors/+/status` | both |
| `entrega/#` | in (passivo para ativo) |
| `ack/#` | in (passivo para ativo) |

Fora da bridge: o `dlq` (de propósito, fica só no broker local) e os atuadores (pendente: `topic city/+/actuators/# both 1`).

## 6. QoS, sessões e repetições

- QoS 1 em todas as filas. QoS 0 não é enfileirado (`queue_qos0_messages false`).
- Consumidores usam `clean_session=False`, `client_id` fixo e assinatura QoS 1.
- A entrega é at-least-once: o mesmo `event_id` pode chegar mais de uma vez (reentrega após reconexão, bridge). Os consumidores deduplicam por `event_id`.
- A fila do G2 é limitada (`MAX_FILA`), com prioridade CRITICAL, WARNING, NORMAL, e a deduplição guarda os últimos `MAX_VISTOS` ids.

## 7. Pendências

1. Acrescentar os atuadores à bridOge.
2. Definir uma única grafia de zona na entrada (hoje os sensores publicam o nome curto).
3. Dar um consumidor e um Last Will ao status do sensor.
4. Definir quem publica o comando e o ack de atuador (G7 e atuador).
