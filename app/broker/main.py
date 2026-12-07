from aaaaa.broker.config import Config
from aaaaa.broker.broker import Broker

if __name__ == "__main__":
    cfg = Config()
    Broker(cfg).run()
