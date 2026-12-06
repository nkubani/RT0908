import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from coordinator import Coordinator
from model import MEASURES_BY_KEY
from mqtt_client import MqttClient
from node import ZigbeeNode

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gateway")

BASE = os.getenv("MQTT_BASE_TOPIC", "zigbee2mqtt")
REPORT_INTERVAL = float(os.getenv("REPORT_INTERVAL", "10"))
NODES_FILE = Path(os.getenv("NODES_FILE", Path(__file__).with_name("nodes.json")))
GET_TIMEOUT = float(os.getenv("GET_TIMEOUT", "30"))


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def device_info(entry):
    n = entry.node
    return {
        "friendly_name": n.name,
        "ieee_address": str(n.ieee),
        "network_address": entry.nwk,
        "type": "Router" if n.role == "router" else "EndDevice",
        "power_source": "Battery" if n.sleepy else "Mains",
        "sleepy": n.sleepy,
        "manufacturer": "URCA-Sim",
        "model_id": "THP-Sensor",
    }


async def main():
    coord = Coordinator("00:12:4b:00:00:00:00:01", pan_id=0x1A62)
    mqtt = MqttClient(
        host=os.getenv("MQTT_HOST", "localhost"),
        port=int(os.getenv("MQTT_PORT", "1883")),
        username=os.environ["MQTT_ZIGBEE_USER"],
        password=os.environ["MQTT_ZIGBEE_PASS"],
        base=BASE,
        subscriptions=["+/get"],
    )
    by_name = {}
    running = set()

    def publish_devices():
        mqtt.publish("bridge/devices",
                     [device_info(e) for e in coord.devices.values()], retain=True)

    def on_state(entry):
        payload = dict(entry.state)
        payload["linkquality"] = entry.lqi
        payload["last_seen"] = iso(entry.last_seen)
        mqtt.publish(entry.node.name, payload, qos=1)

    def on_join(entry):
        log.info("join %s ieee=%s nwk=0x%04X", entry.node.name, entry.node.ieee, entry.nwk)
        mqtt.publish(f"{entry.node.name}/availability", {"state": "online"}, retain=True)
        publish_devices()

    def on_leave(entry):
        log.info("leave %s", entry.node.name)
        mqtt.publish(f"{entry.node.name}/availability", {"state": "offline"}, retain=True)
        publish_devices()

    async def on_connect(client):
        # republie l'etat du pont a chaque (re)connexion
        await client.publish(f"{BASE}/bridge/state", json.dumps({"state": "online"}),
                             qos=1, retain=True)
        await client.publish(f"{BASE}/bridge/info", json.dumps({
            "coordinator": {"ieee_address": str(coord.ieee), "network_address": coord.nwk},
            "network": {"pan_id": coord.pan_id, "channel": coord.channel},
        }), qos=1, retain=True)
        await client.publish(f"{BASE}/bridge/devices",
                             json.dumps([device_info(e) for e in coord.devices.values()]),
                             qos=1, retain=True)
        for e in coord.devices.values():
            await client.publish(f"{BASE}/{e.node.name}/availability",
                                 json.dumps({"state": "online"}), qos=1, retain=True)

    nodes = [ZigbeeNode(d["ieee"], d["name"], d.get("role", "end_device"),
                        sleepy=d.get("sleepy", False),
                        sleep_s=d.get("sleep_s", 20), awake_s=d.get("awake_s", 3))
             for d in json.loads(NODES_FILE.read_text())]
    for n in nodes:
        by_name[n.name] = n
        coord.join(n)
        log.info("join %r", n)

    # branche les callbacks apres les join initiaux : on_connect publie deja tout
    def respond(name, request_id, status, **extra):
        payload = {"request_id": request_id, "status": status, **extra}
        mqtt.publish(f"{name}/get/response", payload, qos=1)

    async def handle_get(name, request_id, keys):
        node = by_name[name]
        respond(name, request_id, "sent")

        def on_pending():
            log.info("get %s %s : noeud endormi, en attente du reveil", name, request_id)
            respond(name, request_id, "pending", reason="sleeping")

        try:
            values, lqi = await asyncio.wait_for(
                coord.read_measures(node.ieee, keys, on_pending), GET_TIMEOUT)
        except asyncio.TimeoutError:
            log.info("get %s %s : expire apres %.0f s", name, request_id, GET_TIMEOUT)
            respond(name, request_id, "expired", timeout=GET_TIMEOUT)
            return
        except Exception as e:
            respond(name, request_id, "error", error=str(e))
            return
        log.info("get %s %s : %s", name, request_id, values)
        respond(name, request_id, "success", values=values, linkquality=lqi)
        on_state(coord.resolve(node.ieee))

    def on_message(topic, raw):
        # topic attendu : <base>/<nom>/get
        parts = topic.split("/")
        if len(parts) != 3 or parts[2] != "get":
            return
        name = parts[1]
        request_id = None
        try:
            req = json.loads(raw)
            if not isinstance(req, dict):
                raise ValueError("objet JSON attendu")
            request_id = str(req.get("request_id", ""))[:64]
            if not request_id:
                raise ValueError("request_id manquant")
            keys = req.get("attributes") or list(MEASURES_BY_KEY)
            if not isinstance(keys, list) or not all(k in MEASURES_BY_KEY for k in keys):
                raise ValueError(f"attributs possibles : {list(MEASURES_BY_KEY)}")
        except ValueError as e:
            log.warning("get invalide sur %s : %s", topic, e)
            respond(name, request_id, "error", error=str(e))
            return
        if name not in by_name:
            respond(name, request_id, "error", error="noeud inconnu")
            return
        task = asyncio.create_task(handle_get(name, request_id, keys))
        running.add(task)
        task.add_done_callback(running.discard)

    coord.on_state = on_state
    coord.on_join = on_join
    coord.on_leave = on_leave
    mqtt.on_connect = on_connect
    mqtt.on_message = on_message

    async with asyncio.TaskGroup() as tg:
        tg.create_task(mqtt.run())
        for n in nodes:
            tg.create_task(n.run(coord.receive, REPORT_INTERVAL))


if __name__ == "__main__":
    asyncio.run(main())