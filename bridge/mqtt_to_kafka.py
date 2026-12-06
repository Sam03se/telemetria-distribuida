import json, time
import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BROKER = "redpanda:9092"
TOPIC = "telemetria-sensores"

# Crear tópico con 4 particiones para permitir paralelismo en los workers
admin = AdminClient({'bootstrap.servers': KAFKA_BROKER})
while True:
    try:
        fs = admin.create_topics([NewTopic(TOPIC, num_partitions=4, replication_factor=1)])
        for t, f in fs.items():
            try:
                f.result()
                print(f"Tópico {t} creado con 4 particiones.")
            except Exception:
                pass
        break
    except Exception:
        print("Esperando a Redpanda...")
        time.sleep(2)

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def on_connect(client, userdata, flags, rc, properties=None):
    print("Bridge conectado a Mosquitto.")
    client.subscribe("iot/telemetria/#", qos=1)

def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode('utf-8'))
        key = data.get("sensor_id", "default").encode('utf-8')
        producer.produce(TOPIC, key=key, value=msg.payload)
        producer.poll(0)
    except Exception as e:
        print(f"Error en bridge: {e}")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

while True:
    try:
        client.connect("mosquitto", 1883, 60)
        break
    except Exception:
        time.sleep(2)

client.loop_forever()