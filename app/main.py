from broker.config import Config
from broker.broker import Broker

if __name__ == "__main__":
    cfg = Config()
    Broker(cfg).run()
