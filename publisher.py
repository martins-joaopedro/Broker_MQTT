import json, os, time
import paho.mqtt.client as mqtt

def evento(i, status="NORMAL"):
    return {
        "event_id": f"evt-{i}", 
        "sensor_id": "sensor-rio-01",
        "zone_id": "zona-sul-jf", 
        "metric_type": "river_level_cm",
        "value": 100.0 + i, 
        "unit": "cm",
        "timestamp": int(time.time() * 1000), 
        "status": status
    }

c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
while True:
    try:
        c.connect(os.getenv("MQTT_HOST", "localhost"), 1883)
        break
    except OSError:
        time.sleep(1)
c.loop_start()

def pub(ev):
    print(f"enviando evento {ev['event_id']}")
    c.publish(f"smartcity/{ev['zone_id']}/{ev['metric_type']}", json.dumps(ev), qos=1)


for i in range(1, 100):
    pub(evento(i))                          # 6 normais

pub(evento(99, "CRITICAL_ALERT"))           # crítico: deve furar a fila
pub(evento(1))                              # duplicado de evt-1

# invalido
c.publish("smartcity/zona-sul-jf/river_level_cm", "lixo{", qos=1)  

time.sleep(1)
c.loop_stop()
print("Publisher terminou", flush=True)