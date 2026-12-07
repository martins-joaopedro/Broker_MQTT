from broker.config import Config
from broker.broker import Broker


def main():
    cfg = Config()
    Broker(cfg).run()


if __name__ == "__main__":
    main()