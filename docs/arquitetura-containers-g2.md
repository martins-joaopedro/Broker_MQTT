# Arquitetura de containers do G2

## Visão geral

O G2 é dividido em três zonas independentes: norte, sul e centro. Cada zona possui um conjunto
de três brokers Mosquitto, um proxy HAProxy e uma aplicação Python do G2.

```mermaid
flowchart LR
    PROD["Sensores e simuladores"]

    subgraph ZN["Rede zone-north-net - 172.20.0.0/16"]
        PN["proxy-norte<br/>mqtt-norte<br/>porta 1883"]
        BN1["broker-norte-1<br/>broker-1"]
        BN2["broker-norte-2<br/>broker-2"]
        BN3["broker-norte-3<br/>broker-3"]
        GN["g2-norte<br/>fila em memória"]
        TN["g2-tools-norte<br/>teste opcional"]
    end

    subgraph ZS["Rede zone-south-net - 172.21.0.0/16"]
        PS["proxy-sul<br/>mqtt-sul<br/>porta 1883"]
        BS1["broker-sul-1<br/>broker-1"]
        BS2["broker-sul-2<br/>broker-2"]
        BS3["broker-sul-3<br/>broker-3"]
        GS["g2-sul<br/>fila em memória"]
        TS["g2-tools-sul<br/>teste opcional"]
    end

    subgraph ZC["Rede zone-center-net - 172.24.0.0/16"]
        PC["proxy-centro<br/>mqtt-centro<br/>porta 1883"]
        BC1["broker-centro-1<br/>broker-1"]
        BC2["broker-centro-2<br/>broker-2"]
        BC3["broker-centro-3<br/>broker-3"]
        GC["g2-centro<br/>fila em memória"]
        TC["g2-tools-centro<br/>teste opcional"]
    end

    subgraph FB["Rede fog-backbone-net - 172.22.0.0/16"]
        PROXIES["Proxies das três zonas"]
    end

    PROD -->|"MQTT host :1883"| PN
    PROD -->|"MQTT host :1884"| PS
    PROD -->|"MQTT host :1885"| PC

    PN --> BN1
    PN --> BN2
    PN --> BN3
    PS --> BS1
    PS --> BS2
    PS --> BS3
    PC --> BC1
    PC --> BC2
    PC --> BC3

    BN1 <-->|"bridge MQTT"| BN2
    BN2 <-->|"bridge MQTT"| BN3
    BS1 <-->|"bridge MQTT"| BS2
    BS2 <-->|"bridge MQTT"| BS3
    BC1 <-->|"bridge MQTT"| BC2
    BC2 <-->|"bridge MQTT"| BC3

    PN --- GN
    PS --- GS
    PC --- GC

    PN --- PROXIES
    PS --- PROXIES
    PC --- PROXIES

    TN -.-> ZN
    TS -.-> ZS
    TC -.-> ZC
```

## Containers por zona

### Norte

| Container | Função | Rede | Exposição |
|---|---|---|---|
| `broker-norte-1` | Mosquitto broker 1 | `zone-north-net` | alias interno `broker-1` |
| `broker-norte-2` | Mosquitto broker 2 | `zone-north-net` | alias interno `broker-2` |
| `broker-norte-3` | Mosquitto broker 3 | `zone-north-net` | alias interno `broker-3` |
| `proxy-norte` | HAProxy e líder pegajoso | norte + fog backbone | host `1883`, interno `1883`, alias `mqtt-norte` |
| `g2-norte` | Aplicação G2 da zona norte | `zone-north-net` | nenhuma porta publicada |
| `g2-tools-norte` | Ferramenta Mosquitto para testes | `zone-north-net` | ativo apenas no profile `test` |

### Sul

| Container | Função | Rede | Exposição |
|---|---|---|---|
| `broker-sul-1` | Mosquitto broker 1 | `zone-south-net` | alias interno `broker-1` |
| `broker-sul-2` | Mosquitto broker 2 | `zone-south-net` | alias interno `broker-2` |
| `broker-sul-3` | Mosquitto broker 3 | `zone-south-net` | alias interno `broker-3` |
| `proxy-sul` | HAProxy e líder pegajoso | sul + fog backbone | host `1884`, interno `1883`, alias `mqtt-sul` |
| `g2-sul` | Aplicação G2 da zona sul | `zone-south-net` | nenhuma porta publicada |
| `g2-tools-sul` | Ferramenta Mosquitto para testes | `zone-south-net` | ativo apenas no profile `test` |

### Centro

| Container | Função | Rede | Exposição |
|---|---|---|---|
| `broker-centro-1` | Mosquitto broker 1 | `zone-center-net` | alias interno `broker-1` |
| `broker-centro-2` | Mosquitto broker 2 | `zone-center-net` | alias interno `broker-2` |
| `broker-centro-3` | Mosquitto broker 3 | `zone-center-net` | alias interno `broker-3` |
| `proxy-centro` | HAProxy e líder pegajoso | centro + fog backbone | host `1885`, interno `1883`, alias `mqtt-centro` |
| `g2-centro` | Aplicação G2 da zona centro | `zone-center-net` | nenhuma porta publicada |
| `g2-tools-centro` | Ferramenta Mosquitto para testes | `zone-center-net` | ativo apenas no profile `test` |

## Fluxo de uma mensagem

```mermaid
sequenceDiagram
    participant Sensor
    participant Proxy as HAProxy da zona
    participant Broker as Broker Mosquitto ativo
    participant G2 as Aplicação g2-<zona>
    participant Fila as EventQueue em memória
    participant Consumidor as G3, G7 ou G8

    Sensor->>Proxy: MQTT QoS 1 - city/...
    Proxy->>Broker: encaminha para o líder saudável
    Broker->>G2: entrega a mensagem assinada
    G2->>G2: valida JSON e contrato
    G2->>Fila: insere com prioridade

    alt evento duplicado
        Fila-->>G2: já pendente ou já entregue
        G2-->>Sensor: DUPLICATE quando já entregue
    else evento novo
        Fila->>G2: retorna evento prioritário
        G2->>Consumidor: publica em entrega/{zone_id}/{metric_type}
        Consumidor-->>Broker: PUBACK QoS 1
        Broker-->>G2: confirmação
        G2->>Fila: marca o event_id como entregue
        G2-->>Sensor: publica ACK DELIVERED
    end
```

## Filas e persistência

A aplicação G2 possui uma `EventQueue` em memória em cada container `g2-norte`, `g2-sul` e
`g2-centro`. Essa fila implementa:

- prioridade `CRITICAL_ALERT`, `WARNING` e `NORMAL`;
- deduplicação por `event_id`;
- limite configurado por `MAX_FILA`;
- devolução de eventos com backoff após falha;
- janela dos últimos `MAX_VISTOS` event IDs entregues;
- ACK `DELIVERED`, `DUPLICATE` e `REJECTED`;
- descarte de mensagens inválidas e overflow em `dlq/...`.

Os brokers Mosquitto possuem persistência em volumes Docker separados:

- `broker-norte-1-data`, `broker-norte-2-data`, `broker-norte-3-data`;
- `broker-sul-1-data`, `broker-sul-2-data`, `broker-sul-3-data`;
- `broker-centro-1-data`, `broker-centro-2-data`, `broker-centro-3-data`.

Essa persistência pertence ao Mosquitto. Reiniciar um container G2 não mantém sua `EventQueue`
em memória.

## Failover dos brokers

O HAProxy usa o backend MQTT em modo TCP e mantém um líder pegajoso:

1. Todas as conexões começam no primeiro broker saudável.
2. Se o líder cair, a próxima chave saudável assume.
3. O broker que retornou permanece como reserva até uma nova falha.
4. Os três brokers de uma zona são ligados por bridges MQTT em cadeia:
   `broker-1 -> broker-2 -> broker-3`.

Os tópicos replicados pelas bridges incluem telemetria, alertas, status de sensores,
`entrega/#` e `ack/#`.

## Redes Docker

| Rede | Subrede | Objetivo |
|---|---|---|
| `zone-north-net` | `172.20.0.0/16` | isolamento da zona norte |
| `zone-south-net` | `172.21.0.0/16` | isolamento da zona sul |
| `zone-center-net` | `172.24.0.0/16` | isolamento da zona centro |
| `fog-backbone-net` | `172.22.0.0/16` | integração dos três proxies |

Os containers dos G2 ficam somente em suas redes de zona. Os proxies ficam em sua rede de zona
e na rede `fog-backbone-net`.
