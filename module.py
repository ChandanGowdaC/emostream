import redis
import json
from threading import Lock
from kafka import KafkaProducer, KafkaConsumer



# Assuming Redis client is set up globally
redis_client = redis.StrictRedis(host='localhost', port=6383, db=0)



# Maintain a registry of subscribers for each cluster
class SubscriberRegistry:
    def __init__(self, limit):
        self.limit = limit  # Maximum allowed subscribers per cluster
        self.lock = Lock()  # Ensures thread-safety
        self.registry = self._get_registry()

    def _get_registry(self):
        # Retrieve the registry from Redis
        registry_data = redis_client.get("subscriber_registry")
        if registry_data:
            return json.loads(registry_data)
        return {}  # If no data exists in Redis, initialize an empty registry

    def _set_registry(self):
        # Update the registry in Redis
        redis_client.set("subscriber_registry", json.dumps(self.registry))

    def add_cluster(self, cluster_id):
        with self.lock:
            if cluster_id not in self.registry:
                self.registry[cluster_id] = 0  # Initialize the cluster with 0 subscribers
            self._set_registry()  # Update the registry in Redis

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
                self.registry[cluster_id] = 0  # Initialize cluster with 0 subscribers
            if self.registry[cluster_id] < self.limit:  # Limit of 5 subscribers per cluster
                self.registry[cluster_id] += 1
                self._set_registry()  # Update the registry in Redis
                return True
            return False

    def unregister(self, cluster_id):
        with self.lock:
            if cluster_id in self.registry and self.registry[cluster_id] > 0:
                self.registry[cluster_id] -= 1
                self._set_registry()  # Update the registry in Redis

    def get_cluster_counts(self):
        with self.lock:
            return self.registry.copy()


# Shared subscriber registry (singleton for the module)
subscriber_registry = SubscriberRegistry(limit=2)


# Main Publisher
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


# Cluster Publisher
class ClusterPublisher:
    def __init__(self, cluster_id):
        self.cluster_id = cluster_id
        # Register cluster in the registry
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
