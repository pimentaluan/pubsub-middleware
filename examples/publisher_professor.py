import sys
import time
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from client.pubsub_client import PubSubClient
from examples.config import BROKERS

client = PubSubClient(BROKERS)

mensagens = [
    ("notas", {"aluno": "Ana", "disciplina": "Matemática", "nota": 9.2}),
    ("frequencia", {"turma": "3º Ano A", "presentes": 28, "faltas": 2}),
    ("notas", {"aluno": "Carlos", "disciplina": "Português", "nota": 8.5}),
    ("frequencia", {"turma": "2º Ano B", "presentes": 25, "faltas": 5}),
]

for topic, payload in mensagens:
    print(f"[PROFESSOR] Publicando em {topic}: {payload}")
    client.publish(topic, payload)
    time.sleep(2)

client.close()
