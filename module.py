import redis
import json
from threading import Lock
from kafka import KafkaProducer, KafkaConsumer
import socket
from threading import Thread
import sys


redis_client = redis.StrictRedis(host='localhost', port=6383, db=0)


class SubscriberRegistry:
    def __init__(self, limit):
        self.limit = limit
        self.lock = Lock()
        self.registry = self._get_registry()

    def _get_registry(self):
        registry_data = redis_client.get("subscriber_registry")
        if registry_data:
            return json.loads(registry_data)
        return {}

    def _set_registry(self):
        redis_client.set("subscriber_registry", json.dumps(self.registry))

    def add_cluster(self, cluster_id):
        with self.lock:
            if cluster_id not in self.registry:
                self.registry[cluster_id] = 0
            self._set_registry()

    def get_least_loaded_cluster(self):
        with self.lock:
            least_loaded_cluster = None
            min_count = float('inf')
            for cluster_id, count in self.registry.items():
                if count < self.limit and count < min_count:
                    least_loaded_cluster = cluster_id
                    min_count = count
            return least_loaded_cluster

    def register(self, cluster_id):
        with self.lock:
            if cluster_id not in self.registry:
                self.registry[cluster_id] = 0
            if self.registry[cluster_id] < self.limit:
                self.registry[cluster_id] += 1
                self._set_registry()
                return True
            return False

    def unregister(self, cluster_id):
        with self.lock:
            if cluster_id in self.registry and self.registry[cluster_id] > 0:
                self.registry[cluster_id] -= 1
                self._set_registry()

    def get_cluster_counts(self):
        with self.lock:
            return self.registry.copy()


subscriber_registry = SubscriberRegistry(limit=2)


class MainPublisher:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        self.consumer = KafkaConsumer(
            'aggregated_emoji',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.publish()

    def publish(self):
        for message in self.consumer:
            self.producer.send('main', value=message.value)
            self.producer.flush()


class ClusterPublisher:
    def __init__(self, cluster_id):
        self.cluster_id = cluster_id
        subscriber_registry.add_cluster(cluster_id)
        print(subscriber_registry.registry)
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        self.consumer = KafkaConsumer(
            'main',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.publish()

    def publish(self):
        for message in self.consumer:
            self.producer.send(
                f'cluster_{self.cluster_id}', value=message.value)
            self.producer.flush()


class Subscriber:
    def __init__(self, subscriber_id):
        self.subscriber_id = subscriber_id
        client_registry.add_subscriber(subscriber_id)
        self.socket_server_thread = Thread(target=self.run_socket_server)
        self.socket_server_thread.start()

        self.cluster_id = subscriber_registry.get_least_loaded_cluster()
        if self.cluster_id is None:
            raise Exception("No cluster available with subscriber capacity.")
        if not subscriber_registry.register(self.cluster_id):
            raise Exception(f"Subscriber limit reached for cluster_{self.cluster_id}.")
        self.consumer = KafkaConsumer(
            f'cluster_{self.cluster_id}',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        print(f"Subscriber {self.subscriber_id} assigned to cluster_{self.cluster_id}")
        self.clients = []

        try:
            self.send_updates()
        finally:
            subscriber_registry.unregister(self.cluster_id)

    def send_updates(self):
        for message in self.consumer:
            data = json.dumps(message.value, ensure_ascii=False).encode('utf-8')
            with self.clients_lock:
                for client in self.clients:
                    try:
                        client.sendall(data)
                    except Exception as e:
                        print(f"Error sending data to client: {e}")
                        self.clients.remove(client)

    def run_socket_server(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind(('127.0.0.1', 6000 + self.subscriber_id))
        server_socket.listen(5)

        print(f"Subscriber {self.subscriber_id} socket server running on port {6000 + self.subscriber_id}")

        self.clients = []
        self.clients_lock = Lock()

        while True:
            client_socket, addr = server_socket.accept()
            with self.clients_lock:
                self.clients.append(client_socket)
            print(f"New client connected: {addr}")


class ClientRegistry:
    def __init__(self, client_limit):
        self.limit = client_limit
        self.lock = Lock()
        self.registry = self._get_registry()

    def _get_registry(self):
        registry_data = redis_client.get("client_registry")
        if registry_data:
            registry = json.loads(registry_data)
            return {int(k): v for k, v in registry.items()}
        return {}

    def _set_registry(self):
        serializable_registry = {str(k): v for k, v in self.registry.items()}
        redis_client.set("client_registry", json.dumps(serializable_registry))

    def add_subscriber(self, subscriber_id):
        with self.lock:
            if subscriber_id not in self.registry:
                self.registry[subscriber_id] = 0
            self._set_registry()

    def get_least_loaded_subscriber(self):
        with self.lock:
            least_loaded_subscriber = None
            min_count = float('inf')
            for subscriber_id, count in self.registry.items():
                if count == 0:
                    return subscriber_id
                if count < self.limit and count < min_count:
                    least_loaded_subscriber = subscriber_id
                    min_count = count
            return least_loaded_subscriber

    def register(self, subscriber_id):
        with self.lock:
            if subscriber_id not in self.registry:
                self.registry[subscriber_id] = 0
            if self.registry[subscriber_id] < self.limit:
                self.registry[subscriber_id] += 1
                self._set_registry()
                return True
            return False

    def unregister(self, subscriber_id):
        with self.lock:
            if subscriber_id in self.registry and self.registry[subscriber_id] > 0:
                self.registry[subscriber_id] -= 1
                self._set_registry()

    def get_subscriber_counts(self):
        with self.lock:
            return self.registry.copy()


client_registry = ClientRegistry(client_limit=2)


class Client:
    def __init__(self):
        self.subscriber_id = self._get_next_available_subscriber()

        if self.subscriber_id is None:
            print("All subscribers are busy")
            sys.exit()

        print(f"Using subscriber {self.subscriber_id}")

        if not client_registry.register(self.subscriber_id):
            raise Exception(f"Client limit reached for subscriber_{self.subscriber_id}.")

    def start_client(self):
        try:
            print(f"Client assigned to subscriber_{self.subscriber_id}")
            self.socket_port = 6000 + self.subscriber_id
            self.receive_updates()
        finally:
            client_registry.unregister(self.subscriber_id)

    def _get_next_available_subscriber(self):
        for subscriber_id in range(1, 5):
            if client_registry.registry.get(subscriber_id, 0) < 2:
                return subscriber_id
        return None

    def receive_updates(self):
        """Connect to the subscriber's socket and receive updates."""
        try:
            client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client_socket.connect(('127.0.0.1', self.socket_port))
            print(f"Connected to subscriber_{self.subscriber_id} socket at port {self.socket_port}")

            while True:
                data = client_socket.recv(1024)
                if not data:
                    break
                json_data = data.decode('utf-8')
                message = json.loads(json_data)
                print(message['emoji_type'] * message['scaled_count'])
        except Exception as e:
            print(f"Error connecting to subscriber socket: {e}")
        finally:
            client_socket.close()
