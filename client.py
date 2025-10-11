import random, datetime, requests, time
import threading
import module as m

emojis = ['\U0001f600', '\U0001f606', '\U0001f923', '\U0001f929', '\U0001f617']

subscriber = m.Client()
subscriber_id = subscriber.subscriber_id

def send_emoji():
    for _ in range(500):
        data = {
            "emoji_type": emojis[random.randint(0, 4)],
            "timestamp": datetime.datetime.now().isoformat()
        }
        res = requests.post('http://127.0.0.1:5000', json=data)

def receive_kafka_messages():
    subscriber.start_client()

send_thread = threading.Thread(target=send_emoji, daemon=True)
receive_thread = threading.Thread(target=receive_kafka_messages, daemon=True)

# Start both threads
send_thread.start()
receive_thread.start()

# Join threads to keep the main program running
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print(f"\n Exiting Gracefully from subscriber {subscriber_id}")
    m.client_registry.unregister(subscriber_id)

