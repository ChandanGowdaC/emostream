from flask import Flask, request
from kafka import KafkaProducer
import json
import datetime

app = Flask(__name__)

producer = KafkaProducer(bootstrap_servers=['localhost:9092'], value_serializer = lambda m: json.dumps(m).encode('ascii'), linger_ms=500)

@app.route('/', methods=['POST'])
def write_emoji():
	data = request.get_json()
	producer.send('emoji', data)
	return 'OK'
		
if __name__ == '__main__':
	app.run(port=5000)
	
