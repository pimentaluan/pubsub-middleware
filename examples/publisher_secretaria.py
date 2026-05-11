import sys
import time
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from client.pubsub_client import PubSubClient
from examples.config import BROKERS

client = PubSubClient(BROKERS)

mensagens = [
    ("avisos", {"titulo": "Reunião de pais", "descricao": "A reunião será às 19h."}),
    ("eventos", {"nome": "Feira de Ciências", "data": "2026-06-10"}),
    ("avisos", {"titulo": "Entrega de boletins", "descricao": "Boletins disponíveis no portal."}),
    ("eventos", {"nome": "Jogos Internos", "modalidade": "Futsal e Vôlei"}),
]

for topic, payload in mensagens:
    print(f"[SECRETARIA] Publicando em {topic}: {payload}")
    resposta = client.publish(topic, payload)
    print(f"[SECRETARIA] Resposta do broker: {resposta['status']} - {resposta['message']}")
    time.sleep(2)

client.close()
