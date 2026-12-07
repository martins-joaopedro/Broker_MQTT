import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
for pasta in (RAIZ / "mosquitto", RAIZ / "tools", RAIZ / "app", Path(__file__).resolve().parent):
    sys.path.insert(0, str(pasta))
