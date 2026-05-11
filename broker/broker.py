import argparse
import json
import socket
import threading
from queue import Queue
from typing import Dict, List, Tuple

ClientSocket = socket.socket


class PubSubBroker:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.topics: Dict[str, List[ClientSocket]] = {}
        self.queues: Dict[str, Queue] = {}
        self.lock = threading.Lock()
        self.running = True

    def start(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen()

        print(f"[BROKER] Rodando em {self.host}:{self.port}")

        try:
            while self.running:
                client, address = server.accept()
                print(f"[BROKER] Cliente conectado: {address}")
                threading.Thread(
                    target=self.handle_client,
                    args=(client, address),
                    daemon=True,
                ).start()
        finally:
            server.close()

    def handle_client(self, client: ClientSocket, address: Tuple[str, int]):
        buffer = ""
        try:
            while True:
                data = client.recv(4096)
                if not data:
                    break

                buffer += data.decode("utf-8")

                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if not line.strip():
                        continue

                    try:
                        request = json.loads(line)
                        self.process_request(client, request)
                    except json.JSONDecodeError:
                        self.send_json(client, {
                            "status": "error",
                            "message": "JSON inválido"
                        })
        except ConnectionResetError:
            pass
        finally:
            self.remove_client_from_all_topics(client)
            try:
                client.close()
            except OSError:
                pass
            print(f"[BROKER] Cliente desconectado: {address}")

    def process_request(self, client: ClientSocket, request: dict):
        action = request.get("action")
        topic = request.get("topic")

        if action not in {"publish", "subscribe", "unsubscribe"}:
            self.send_json(client, {
                "status": "error",
                "message": "Ação inválida"
            })
            return

        if not topic:
            self.send_json(client, {
                "status": "error",
                "message": "Tópico não informado"
            })
            return

        if action == "subscribe":
            self.subscribe(client, topic)
        elif action == "unsubscribe":
            self.unsubscribe(client, topic)
        elif action == "publish":
            payload = request.get("payload", {})
            self.publish(client, topic, payload)

    def subscribe(self, client: ClientSocket, topic: str):
        with self.lock:
            if topic not in self.topics:
                self.topics[topic] = []
                self.queues[topic] = Queue()
                threading.Thread(
                    target=self.dispatch_messages,
                    args=(topic,),
                    daemon=True,
                ).start()
                print(f"[BROKER] Tópico criado: {topic}")

            if client not in self.topics[topic]:
                self.topics[topic].append(client)

        self.send_json(client, {
            "status": "ok",
            "message": f"Inscrito no tópico '{topic}'"
        })

    def unsubscribe(self, client: ClientSocket, topic: str):
        removed = False
        with self.lock:
            if topic in self.topics and client in self.topics[topic]:
                self.topics[topic].remove(client)
                removed = True
                self.cleanup_topic_if_empty(topic)

        self.send_json(client, {
            "status": "ok" if removed else "warning",
            "message": f"Inscrição removida do tópico '{topic}'" if removed else f"Cliente não estava inscrito em '{topic}'"
        })

    def publish(self, client: ClientSocket, topic: str, payload: dict):
        with self.lock:
            subscribers = list(self.topics.get(topic, []))

            if not subscribers:
                self.send_json(client, {
                    "status": "discarded",
                    "message": f"Mensagem descartada: tópico '{topic}' não possui inscritos"
                })
                return

            if topic not in self.queues:
                self.queues[topic] = Queue()

            self.queues[topic].put({
                "topic": topic,
                "payload": payload,
            })

        self.send_json(client, {
            "status": "ok",
            "message": f"Mensagem publicada no tópico '{topic}'"
        })

    def dispatch_messages(self, topic: str):
        print(f"[BROKER] Dispatcher iniciado para tópico: {topic}")

        while True:
            with self.lock:
                if topic not in self.queues:
                    break
                queue = self.queues[topic]

            message = queue.get()

            with self.lock:
                subscribers = list(self.topics.get(topic, []))

            disconnected = []
            for subscriber in subscribers:
                try:
                    self.send_json(subscriber, {
                        "type": "message",
                        "topic": topic,
                        "payload": message["payload"]
                    })
                except OSError:
                    disconnected.append(subscriber)

            if disconnected:
                with self.lock:
                    for subscriber in disconnected:
                        if topic in self.topics and subscriber in self.topics[topic]:
                            self.topics[topic].remove(subscriber)
                    self.cleanup_topic_if_empty(topic)

            queue.task_done()

        print(f"[BROKER] Dispatcher finalizado para tópico: {topic}")

    def remove_client_from_all_topics(self, client: ClientSocket):
        with self.lock:
            for topic in list(self.topics.keys()):
                if client in self.topics[topic]:
                    self.topics[topic].remove(client)
                    self.cleanup_topic_if_empty(topic)

    def cleanup_topic_if_empty(self, topic: str):
        if topic in self.topics and len(self.topics[topic]) == 0:
            del self.topics[topic]
            if topic in self.queues:
                self.queues[topic].put({"topic": topic, "payload": {}})
                del self.queues[topic]
            print(f"[BROKER] Tópico removido por falta de inscritos: {topic}")

    @staticmethod
    def send_json(client: ClientSocket, data: dict):
        client.sendall((json.dumps(data, ensure_ascii=False) + "\n").encode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Broker Pub/Sub")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    broker = PubSubBroker(args.host, args.port)
    broker.start()


if __name__ == "__main__":
    main()
