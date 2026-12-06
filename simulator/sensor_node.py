import json, os, random, time
import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_BROKER", "mosquitto")
INTERVAL = float(os.getenv("SEND_INTERVAL", "0.2"))
ZONAS = ["Norte-Quito", "Centro-Quito", "Sur-Quito", "Valles"]

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

while True:
    try:
        client.connect(BROKER, 1883, 60)
        break
    except Exception:
        print("Esperando broker MQTT...")
        time.sleep(2)

client.loop_start()
print("Simulador IoT transmitiendo telemetría...")

while True:
    zona = random.choice(ZONAS)
    sensor_id = f"sensor-{random.randint(1, 20)}"
    # 10% de probabilidad de generar una anomalía (>85)
    valor = round(random.uniform(86.0, 99.0), 2) if random.random() < 0.1 else round(random.uniform(20.0, 75.0), 2)

    payload = {
        "sensor_id": sensor_id,
        "zona": zona,
        "valor": valor,
        "ts_origen": time.time()
    }
    client.publish(f"iot/telemetria/{zona}", json.dumps(payload), qos=1)
    time.sleep(INTERVAL)