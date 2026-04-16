# IoT MQTT Weather Monitor

A desktop dashboard for visualizing real-time sensor data (temperature, humidity, light, sound) from IoT devices over MQTT for a Junia IOT Project. Data is persisted in a local SQLite database and displayed with live-updating charts.

## Prerequisites

- [Rust](https://rustup.rs/) (stable toolchain)
- Linux: `libgtk-3-dev`, `libssl-dev` (Ubuntu/Debian: `sudo apt install libgtk-3-dev libssl-dev pkg-config`)
- Python 3 + `paho-mqtt`, only if you want to run the device simulator (`pip install paho-mqtt`)
- Open MQTT Port (1883 or relevant testing port)

## Setup

```bash
git clone https://github.com/LeoDumas/mqtt_iot_junia.git
cd mqtt_iot_junia
cargo build --release
cargo run --release
```

The app reads `settings.json` from the working directory on startup.

## Configuration - `settings.json`

```json
{
    "use_embedded_broker": true,
    "broker_host": "127.0.0.1",
    "broker_port": 1883,
    "topic": "device/#",
    "qos": 1,
    "max_cache_items": 1000
}
```

| Field | Description |
|---|---|
| `use_embedded_broker` | `true`, start the built-in rumqttd broker. `false`, connect to an existing MQTT broker. |
| `broker_host` | Hostname or IP of the MQTT broker. |
| `broker_port` | Port of the MQTT broker (default MQTT port: `1883`). |
| `topic` | MQTT topic to subscribe to. `device/#` catches all sub-topics under `device/`. |
| `qos` | Quality of Service level: `0` = at most once, `1` = at least once. |
| `max_cache_items` | Maximum number of messages kept in memory for display. Older entries are dropped (FIFO). |

**Using an external broker:** set `use_embedded_broker` to `false` and point `broker_host`/`broker_port` at the external broker (ex: Mosquitto).

## MQTT Payload Format

Devices must publish JSON in this format:

```json
{
    "MAC_ADDRESS": "AA:BB:CC:DD:EE:01",
    "TIMESTAMP": "2024-01-15T10:30:00",
    "METRICS": {
        "TEMPERATURE": 22.5,
        "HUMIDITY": 55.0,
        "LIGHT": 400.0,
        "SOUND": 45.0
    }
}
```

All fields in `METRICS` are optional — a device can send only the sensors it has.

## Device Simulator

To test without real hardware, run the included Python simulator. It emulates two devices publishing on `device/LS` (light & sound, every 10 s) and `device/HT` (temperature & humidity, every 60 s).

```bash
python mock_devices.py
```

The python script needs to be changed to use an external broker.

## Alert System

A device signals an error by setting the least significant bit of the last byte of its MAC address to `1` (e.g. `AA:BB:CC:DD:EE:01`). The dashboard will display a dismissible alert banner for that device.

## Data Storage

All received messages are stored in `weather_data.db` (SQLite), created automatically on first run. The file is located in the working directory.
