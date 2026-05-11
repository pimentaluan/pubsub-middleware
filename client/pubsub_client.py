import hashlib
import json
import socket
import threading
from queue import Empty, Queue
from typing import Callable, Dict, List, Optional, Tuple

BrokerAddress = Tuple[str, int]


class PubSubClient:
    """
    Biblioteca cliente do middleware Pub/Sub.

    A aplicação usa apenas publish, subscribe e unsubscribe.
    Internamente, a biblioteca decide qual broker usar com base no tópico,
    oferecendo transparência para o cliente.
    """

    def __init__(self, brokers: List[BrokerAddress]):
        if not brokers:
            raise ValueError("É necessário informar pelo menos um broker")

        self.brokers = brokers
        self.connections: Dict[BrokerAddress, socket.socket] = {}
        self.callbacks: Dict[str, Callable[[str, dict], None]] = {}
        self.listeners_started: Dict[BrokerAddress, bool] = {}
        self.response_queues: Dict[BrokerAddress, Queue] = {}
        self.lock = threading.Lock()

    def _broker_for_topic(self, topic: str) -> BrokerAddress:
        digest = hashlib.md5(topic.encode("utf-8")).hexdigest()
        index = int(digest, 16) % len(self.brokers)
        return self.brokers[index]

    def _get_connection(self, broker: BrokerAddress) -> socket.socket:
        with self.lock:
            if broker not in self.connections:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.connect(broker)
                self.connections[broker] = sock
                self.listeners_started[broker] = False
                self.response_queues[broker] = Queue()

        self._start_listener_if_needed(broker)
        return self.connections[broker]

    def _send(self, broker: BrokerAddress, data: dict) -> dict:
        sock = self._get_connection(broker)
        sock.sendall((json.dumps(data, ensure_ascii=False) + "\n").encode("utf-8"))
        return self._wait_response(broker)

    def publish(self, topic: str, payload: dict) -> dict:
        broker = self._broker_for_topic(topic)
        return self._send(broker, {
            "action": "publish",
            "topic": topic,
            "payload": payload,
        })

    def subscribe(self, topic: str, callback: Callable[[str, dict], None]) -> dict:
        broker = self._broker_for_topic(topic)
        self.callbacks[topic] = callback
        return self._send(broker, {
            "action": "subscribe",
            "topic": topic,
        })

    def unsubscribe(self, topic: str) -> dict:
        broker = self._broker_for_topic(topic)
        response = self._send(broker, {
            "action": "unsubscribe",
            "topic": topic,
        })
        if topic in self.callbacks:
            del self.callbacks[topic]
        return response

    def _start_listener_if_needed(self, broker: BrokerAddress):
        with self.lock:
            if self.listeners_started.get(broker):
                return
            self.listeners_started[broker] = True
            sock = self.connections[broker]

        threading.Thread(
            target=self._listen,
            args=(sock,),
            daemon=True,
        ).start()

    def _listen(self, sock: socket.socket):
        buffer = ""
        while True:
            try:
                data = sock.recv(4096)
                if not data:
                    break

                buffer += data.decode("utf-8")
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if not line.strip():
                        continue

                    response = json.loads(line)
                    if response.get("type") == "message":
                        topic = response.get("topic")
                        payload = response.get("payload")
                        callback = self.callbacks.get(topic)
                        if callback:
                            callback(topic, payload)
                    else:
                        broker = self._broker_from_socket(sock)
                        if broker is not None:
                            self.response_queues[broker].put(response)
            except (OSError, json.JSONDecodeError):
                break

    def _wait_response(self, broker: BrokerAddress) -> dict:
        try:
            response = self.response_queues[broker].get(timeout=5)
        except Empty:
            response = {
                "status": "error",
                "message": "Broker não respondeu a tempo",
            }

        print(f"[CLIENTE] {response.get('status')}: {response.get('message')}")
        return response

    def _broker_from_socket(self, sock: socket.socket) -> Optional[BrokerAddress]:
        with self.lock:
            for broker, connection in self.connections.items():
                if connection is sock:
                    return broker
        return None

    def close(self):
        for sock in self.connections.values():
            try:
                sock.close()
            except OSError:
                pass
