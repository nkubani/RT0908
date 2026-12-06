"""Tableau de bord : ecoute zigbee/#, thread/#, lorawan/#, valide, stocke en SQLite et sert l'UI."""
import asyncio
import json
import os
import sqlite3
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import aiomqtt
from aiohttp import web

NETWORKS = {
    "zigbee": os.getenv("MQTT_BASE_TOPIC", "zigbee"),
    "thread": os.getenv("THREAD_BASE_TOPIC", "thread"),
    "lorawan": os.getenv("LORAWAN_BASE_TOPIC", "lorawan"),
}
RANGES = {"temperature": (-40, 60), "humidity": (0, 100), "pressure": (900, 1100), "battery": (0, 100)}
STATIC = Path(__file__).with_name("static")
DB_PATH = Path(os.getenv("DB_PATH", "/data/measures.db"))

state = {net: {"bridge": {}, "devices": {}, "nodes": {}} for net in NETWORKS}
log = deque(maxlen=300)
seen = deque(maxlen=500)
requests = {}
counters = {"received": 0, "rejected": 0, "duplicates": 0}
mqtt = None


def init_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""CREATE TABLE IF NOT EXISTS measures (
        id INTEGER PRIMARY KEY, ts REAL, network TEXT, node TEXT,
        temperature REAL, humidity REAL, pressure REAL, battery REAL, link TEXT)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_measures ON measures (network, node, ts DESC)")
    conn.execute("CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER)")
    for name in counters:
        conn.execute("INSERT OR IGNORE INTO counters VALUES (?, 0)", (name,))
    conn.commit()
    for name, val in conn.execute("SELECT name, value FROM counters"):
        if name in counters:
            counters[name] = val
    for net, node, ts, t, h, p, b, link in conn.execute(
            "SELECT network, node, ts, temperature, humidity, pressure, battery, link "
            "FROM measures WHERE id IN (SELECT MAX(id) FROM measures GROUP BY network, node)"):
        if net in state:
            vals = {"temperature": t, "humidity": h, "pressure": p, "battery": b,
                    "last_seen": datetime.fromtimestamp(ts, timezone.utc).isoformat()}
            if link:
                vals["link"] = link
            state[net]["nodes"][node] = {"values": vals, "online": None, "last_get": None}
    return conn


db = init_db()


def inc(name):
    counters[name] += 1
    db.execute("UPDATE counters SET value = ? WHERE name = ?", (counters[name], name))
    db.commit()


def link_str(p):
    if p.get("rssi") is not None:
        return f"{p['rssi']} dBm" + (f" · SNR {p['snr']} dB · SF{p['sf']}" if p.get("snr") is not None else "")
    return f"LQI {p['linkquality']}" if p.get("linkquality") is not None else ""


def parse_ts(iso_str):
    try:
        return datetime.fromisoformat(str(iso_str).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return time.time()


def on_message(topic, payload):
    try:
        payload = json.loads(payload)
    except ValueError:
        payload = payload.decode(errors="replace")

    base, _, rest = topic.partition("/")
    net = next((n for n, b in NETWORKS.items() if b == base), None)
    if net is None:
        return
    log.append({"ts": time.time(), "net": net, "topic": topic, "payload": payload})

    parts = rest.split("/")
    s = state[net]
    if parts[0] == "bridge":
        if parts[1] == "devices" and isinstance(payload, list):
            s["devices"] = {d.get("friendly_name") or d.get("name"): d for d in payload}
        else:
            s["bridge"][parts[1]] = payload
        return

    if len(parts) == 1:
        bad = ({k: payload[k] for k, (lo, hi) in RANGES.items()
                if k in payload and not (isinstance(payload[k], (int, float))
                                         and not isinstance(payload[k], bool) and lo <= payload[k] <= hi)}
               if isinstance(payload, dict) else "non-json")
        if not isinstance(payload, dict) or bad or not any(k in payload for k in RANGES):
            inc("rejected")
            print(f"mesure rejetee {net}/{parts[0]} : {bad or 'donnees manquantes'}", flush=True)
            return
        key = ((net, parts[0], "fcnt", payload["f_cnt"]) if "f_cnt" in payload else
               (net, parts[0], payload.get("last_seen"), *(payload.get(k) for k in RANGES)))
        if key in seen:
            inc("duplicates")
            return
        seen.append(key)
        inc("received")
        ts = parse_ts(payload.get("last_seen"))
        db.execute("INSERT INTO measures (ts, network, node, temperature, humidity, pressure, battery, link) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                   (ts, net, parts[0], *(payload.get(k) for k in RANGES), link_str(payload)))
        db.commit()
        node = s["nodes"].setdefault(parts[0], {"values": {}, "online": None, "last_get": None})
        node["values"] = payload
    elif parts[1] == "availability" and isinstance(payload, dict):
        node = s["nodes"].setdefault(parts[0], {"values": {}, "online": None, "last_get": None})
        node["online"] = payload.get("state") == "online"
    elif parts[1:] == ["get", "response"] and isinstance(payload, dict):
        node = s["nodes"].setdefault(parts[0], {"values": {}, "online": None, "last_get": None})
        node["last_get"] = payload
        rid = payload.get("request_id")
        if rid in requests:
            requests[rid].update(payload)


async def mqtt_loop():
    global mqtt
    user = os.getenv("MQTT_USER") or os.environ["MQTT_ZIGBEE_USER"]
    passwd = os.getenv("MQTT_PASS") or os.environ["MQTT_ZIGBEE_PASS"]
    while True:
        try:
            async with aiomqtt.Client(
                    os.getenv("MQTT_HOST", "localhost"), int(os.getenv("MQTT_PORT", "1883")),
                    username=user, password=passwd,
                    identifier=f"dashboard-{uuid.uuid4().hex[:6]}") as client:
                mqtt = client
                for base in NETWORKS.values():
                    await client.subscribe(f"{base}/#", qos=1)
                async for m in client.messages:
                    on_message(str(m.topic), m.payload)
        except aiomqtt.MqttError as e:
            print("MQTT :", e, "- nouvel essai dans 3 s", flush=True)
        mqtt = None
        await asyncio.sleep(3)


async def index(_):
    return web.FileResponse(STATIC / "index.html")


async def get_state(_):
    lora = state["lorawan"]["bridge"].get("info", {}).get("network", {})
    rej = counters["rejected"] + lora.get("rejected", 0) + lora.get("replayed", 0)
    dup = counters["duplicates"] + lora.get("duplicates", 0) + lora.get("merged", 0)
    return web.json_response({
        "connected": mqtt is not None,
        "counters": {"received": counters["received"] + rej, "rejected": rej, "duplicates": dup},
        "networks": state,
        "log": list(log),
    })


async def read_node(request):
    """Publie <base>/<noeud>/get : le pont repond sur <base>/<noeud>/get/response."""
    net, name = request.match_info["net"], request.match_info["name"]
    base = NETWORKS.get(net)
    if base is None or mqtt is None:
        return web.json_response({"error": "indisponible"}, status=503)
    rid = uuid.uuid4().hex[:8]
    req = {"request_id": rid, "network": net, "node": name, "status": "sent", "ts": time.time()}
    requests[rid] = req
    if len(requests) > 200:
        requests.pop(next(iter(requests)))
    await mqtt.publish(f"{base}/{name}/get", json.dumps({"request_id": rid}), qos=1)
    return web.json_response(req)


async def get_request(request):
    req = requests.get(request.match_info["id"])
    return web.json_response(req) if req else web.json_response({"error": "inconnu"}, status=404)


async def get_history(request):
    net, name = request.match_info["net"], request.match_info["name"]
    rows = db.execute(
        "SELECT ts, temperature, humidity, pressure, battery, link FROM measures "
        "WHERE network = ? AND node = ? ORDER BY ts DESC LIMIT 50", (net, name)).fetchall()
    return web.json_response([
        {"ts": r[0], "temperature": r[1], "humidity": r[2], "pressure": r[3], "battery": r[4], "link": r[5]}
        for r in rows])


async def start_mqtt(app):
    app["mqtt"] = asyncio.create_task(mqtt_loop())


app = web.Application()
app.router.add_get("/", index)
app.router.add_static("/static", STATIC)
app.router.add_get("/api/state", get_state)
app.router.add_post("/api/{net}/{name}/get", read_node)
app.router.add_get("/api/requests/{id}", get_request)
app.router.add_get("/api/{net}/{name}/history", get_history)
app.on_startup.append(start_mqtt)

if __name__ == "__main__":
    web.run_app(app, port=int(os.getenv("PORT", "8090")))
