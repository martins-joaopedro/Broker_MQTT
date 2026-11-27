# broker/main.py
from grupo2.config import Config
from grupo2.broker import Broker

if __name__ == "__main__":
    cfg = Config()
    Broker(cfg).run()