import time
import json
import random
from datetime import datetime
import paho.mqtt.client as mqtt

BROKER = "127.0.0.1"
PORT = 1883
TOPIC_LS = "device/LS"
TOPIC_HT = "device/HT"

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect(BROKER, PORT)
client.loop_start()

print(f"Connected to {BROKER}:{PORT}.")
print("Starting device simulation (Press Ctrl+C to stop)...\n")

last_10s = 0
last_60s = 0

try:
    while True:
        now = time.time()
        current_time_str = datetime.now().isoformat(timespec='seconds')

        if now - last_10s >= 10:
            payload_ls = {
                "MAC_ADDRESS": "AA:BB:CC:DD:EE:01",
                "TIMESTAMP": current_time_str,
                "METRICS": {
                    "LIGHT": round(random.uniform(100.0, 800.0), 2),
                    "SOUND": round(random.uniform(30.0, 90.0), 2)
                }
            }
            client.publish(TOPIC_LS, json.dumps(payload_ls), qos=1)
            print(f"[10s] Device 01 sent to {TOPIC_LS}: {payload_ls['METRICS']}")
            last_10s = now

        if now - last_60s >= 60:
            payload_th = {
                "MAC_ADDRESS": "AA:BB:CC:DD:EE:02",
                "TIMESTAMP": current_time_str,
                "METRICS": {
                    "TEMPERATURE": round(random.uniform(15.0, 35.0), 2),
                    "HUMIDITY": round(random.uniform(30.0, 80.0), 2)
                }
            }
            client.publish(TOPIC_HT, json.dumps(payload_th), qos=1)
            print(f"[60s] Device 02 sent to {TOPIC_HT}: {payload_th['METRICS']}")
            last_60s = now

        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping simulation...")
    client.loop_stop()
    client.disconnect()
