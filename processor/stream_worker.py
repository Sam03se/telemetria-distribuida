import json, socket, time
from confluent_kafka import Consumer
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

NODE_ID = socket.gethostname()

conf = {
    'bootstrap.servers': 'redpanda:9092',
    'group.id': 'grupo-procesadores-iot',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['telemetria-sensores'])

influx = InfluxDBClient(url="http://influxdb:8086", token="token-secreto-telemetria", org="udla_dist")
write_api = influx.write_api(write_options=SYNCHRONOUS)

print(f"[{NODE_ID}] Worker listo y esperando particiones...")

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue
    try:
        data = json.loads(msg.value().decode('utf-8'))
        latencia_ms = round((time.time() - data['ts_origen']) * 1000, 2)
        alerta = 1 if data['valor'] > 85.0 else 0

        point = (
            Point("lectura_sensor")
            .tag("zona", data['zona'])
            .tag("sensor_id", data['sensor_id'])
            .tag("procesado_por", NODE_ID)
            .field("valor", float(data['valor']))
            .field("latencia_ms", float(latencia_ms))
            .field("alerta", alerta)
        )
        write_api.write(bucket="telemetria", record=point)
    except Exception as e:
        print(f"[{NODE_ID}] Error procesando: {e}")