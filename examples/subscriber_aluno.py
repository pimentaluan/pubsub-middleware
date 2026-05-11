import sys
import time
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from client.pubsub_client import PubSubClient
from examples.config import BROKERS


def on_message(topic, payload):
    print(f"[ALUNO] Mensagem recebida no tópico '{topic}': {payload}")


client = PubSubClient(BROKERS)
client.subscribe("avisos", on_message)
client.subscribe("notas", on_message)
client.subscribe("eventos", on_message)

print("[ALUNO] Inscrito em avisos, notas e eventos. Pressione Ctrl+C para sair.")

try:
    time.sleep(8)
    print("[ALUNO] Cancelando inscrição do tópico 'eventos'.")
    client.unsubscribe("eventos")

    while True:
        time.sleep(1)
except KeyboardInterrupt:
    client.close()
