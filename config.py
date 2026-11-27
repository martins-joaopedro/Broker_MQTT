# broker/config.py
import os

class Config:
    def __init__(self):
        self.node_id   = os.environ["NODE_ID"]
        self.zone_id   = os.environ["ZONE_ID"]
        self.registry  = os.environ["REGISTRY_ADDR"]
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.grpc_port = int(os.getenv("GRPC_PORT", 50051))
        
        