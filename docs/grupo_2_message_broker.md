# 📨 Descritivo do Grupo 2: Ingestion Message Broker

**Módulo:** Ingestion Message Broker & Event Bus  
**Capítulo de SD Mapeado:** Capítulo 04 — Comunicação em Sistemas Distribuídos (Sockets, MOM, RPC e Publish-Subscribe)  
**Tecnologias Sugeridas:** Mosquitto MQTT, RabbitMQ, Go (Goroutines + Sockets), Python (asyncio) ou gRPC  

---

## 1. Responsabilidades do Módulo

1. **Recepção de Telemetria de Alta Vazão**: Receber pacotes de dados enviados pelos sensores urbanos (nível de rio, chuva, temperatura) via protocolos leves de IoT (MQTT, CoAP ou gRPC/Sockets TCP).
2. **Arquitetura Publish-Subscribe por Tópicos**: Organizar a distribuição das mensagens em tópicos estruturados por zona e tipo de sensor (ex: `city/zone-south/river-level`).
3. **Garantias de Entrega (QoS)**:
   - **QoS 0 (Transiente)**: Para leituras rotineiras de sensores sem confirmação de entrega.
   - **QoS 1/2 (Persistente)**: Para mensagens de alerta que exigem confirmação de recebimento (*ACK*).
4. **Buffer de Retenção Temporária**: Armazenar em fila na memória/disco caso os consumidores (Engines de Timeseries/CEP) fiquem temporariamente indisponíveis.

---

## 2. Estrutura de Tópicos Padrão

* `city/{zone_id}/telemetry/{metric_type}` (Ex: `city/zona-sul-jf/telemetry/river_level_cm`)
* `city/{zone_id}/alerts/critical`
* `city/{zone_id}/actuators/{actuator_id}`

---

## 3. Código de Exemplo (`mqtt_ingestion_broker.py`)

```python
import json
import paho.mqtt.client as mqtt

# Configurações do Broker de Ingestão de Névoa
BROKER_PORT = 1883
TOPIC_TELEMETRY = "city/+/telemetry/+"
TOPIC_ALERTS = "city/+/alerts/+"

def on_connect(client, userdata, flags, rc):
    print(f"[BROKER OK] Ingestion Message Broker conectado com código de resultado: {rc}")
    client.subscribe(TOPIC_TELEMETRY, qos=0)
    client.subscribe(TOPIC_ALERTS, qos=1)
    print(f"[BROKER SUB] Inscrito nos tópicos: {TOPIC_TELEMETRY} e {TOPIC_ALERTS}")

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        print(f"[EVENT RECEIVED] Tópico: {msg.topic} | Sensor: {payload.get('sensor_id')} | Valor: {payload.get('value')}")
        
        # Se for um alerta crítico, repassa com prioridade
        if payload.get("status") == "CRITICAL_ALERT":
            print(f"[BROKER CRITICAL] Repassando Alerta Urgente da zona: {payload.get('zone_id')}")
            # Repassa para o barramento de alta prioridade
            client.publish(f"city/{payload.get('zone_id')}/actuators/emergency", json.dumps(payload), qos=1)
            
    except Exception as e:
        print(f"[BROKER ERROR] Falha ao processar mensagem no tópico {msg.topic}: {e}")

client = mqtt.Client(client_id="fog_broker_zone_south")
client.on_connect = on_connect
client.on_message = on_message

if __name__ == "__main__":
    print("[START] Inicializando Ingestion Message Broker da Névoa (Grupo 2)...")
    # Em produção, pode ser um servidor Mosquitto rodando via Docker ou código customizado
    client.connect("localhost", BROKER_PORT, 60)
    client.loop_forever()
```
