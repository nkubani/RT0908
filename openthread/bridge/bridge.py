"""
Pont Thread <-> MQTT

Tourne dans le reseau du conteneur OTBR :
  - topologie lue via l'API REST de l'OTBR ;
  - mesures lues en CoAP : GET coap://[ML-EID]/<ressource> ; la ressource "sensors"
    des noeuds renvoie un JSON {"temperature", "humidity", "pressure", "battery"}.

Topics publies :
  <base>/bridge/state          {"state": "online"|"offline"}   (retenu)
  <base>/bridge/info           infos du reseau Thread           (retenu)
  <base>/bridge/devices        liste des noeuds                 (retenu)
  <base>/<noeud>               {"temperature": 22.5, "humidity": 48.1, "pressure": 1012.6,
                                "battery": 87, "last_seen": ...}
  <base>/<noeud>/availability  {"state": "online"|"offline"}   (retenu)
  <base>/<noeud>/get           lecture a la demande {"request_id": ...}
  <base>/<noeud>/get/response  {"request_id", "status", "values"}
"""
import asyncio
import ipaddress
import json
import os
import uuid
from datetime import datetime, timezone

import aiohttp
import aiomqtt
from aiocoap import GET, Context, Message

BASE = os.getenv("MQTT_BASE_TOPIC", "thread")
REST = os.getenv("OTBR_REST", "http://localhost:8081")
RESOURCES = os.getenv("COAP_RESOURCES", "sensors").split(",")
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "15"))
TOPO_INTERVAL = float(os.getenv("TOPO_INTERVAL", "30"))
MAX_FAILURES = int(os.getenv("MQTT_MAX_FAILURES", "10"))   # 10 x 3 s sans broker -> arrêt pour relancer le Docker

mqtt = None       # client MQTT connecte (None sinon)
http = None       # session HTTP vers l'OTBR
coap = None       # contexte CoAP
devices = {}      # ext_address -> description du noeud
online = {}       # ext_address -> dernier état connu (True / False)


def rloc(v):
    """Formatage du RLOC16 en 0x... (l'API renvoie parfois un entier)."""
    return f"0x{v:04x}" if isinstance(v, int) else v


def log(*args):
    print(*args, flush=True)


async def publish(topic, payload, retain=False):
    """Publie un dictionnaire JSON sur MQTT en QoS 1."""
    try:
        await mqtt.publish(f"{BASE}/{topic}", json.dumps(payload), qos=1, retain=retain)
    except (AttributeError, aiomqtt.MqttError):     # Ignore si le Broker n'est pas encore connecté
        pass


# ---------- API REST OTBR ----------

async def rest(method, path, body=None):
    """Envoie une requete a l'API OTBR et renvoie le JSON."""
    headers = {"Content-Type": "application/vnd.api+json"}
    async with http.request(method, REST + path, json=body, headers=headers) as r:
        r.raise_for_status()
        # Si le statut est 204 (No Content), retourne None ; sinon parse le JSON
        return await r.json(content_type=None) if r.status != 204 else None


async def run_action(type_, attributes):
    """Lance une tâche asynchrone OTBR (/api/actions), attend sa fin et renvoie l'id du résultat."""
    res = await rest("POST", "/api/actions", {"data": [{"type": type_, "attributes": attributes}]})
    action_id = res["data"][0]["id"]
    result = None
    # Interroge l'état de la tâche toutes les secondes (max 15s).
    for _ in range(15):
        await asyncio.sleep(1)
        a = (await rest("GET", f"/api/actions/{action_id}"))["data"]
        if a["attributes"]["status"] in ("completed", "failed", "stopped"):
            result = ((a.get("relationships") or {}).get("result") or {}).get("data", {}).get("id")
            break
    # Supprime la tâche de l'OTBR
    await rest("DELETE", f"/api/actions/{action_id}")
    return result


async def diagnostic(ext):
    """Interroge un routeur Thread pour récupérer ses voisins, enfants et RSSI."""
    rid = await run_action("getNetworkDiagnosticTask", {
        "destination": ext, "destinationType": "extended",
        "types": ["rloc16", "children", "routerNeighbors"], "timeout": 10})
    if rid is None:
        return {}
    # Récupère le diagnostic généré par la tâche
    return (await rest("GET", f"/api/diagnostics/{rid}"))["data"]["attributes"]


async def refresh_topology():
    """Récupère la topologie Thread et met à jour les informations sur /bridge/info et /bridge/devices."""
    global devices
    # Information générales du réseau Thread : préfixes IPv6 servant pour le ML-EID
    node = await rest("GET", "/node")
    dataset = await rest("GET", "/node/dataset/active")
    prefix = ipaddress.IPv6Network(dataset["meshLocalPrefix"])
    await publish("bridge/info", {"network": {
        "name": node["networkName"],
        "pan_id": dataset["panId"],
        "channel": dataset["channel"],
        "mesh_local_prefix": dataset["meshLocalPrefix"],
        "border_router": node["extAddress"],
        "state": node["state"],
    }}, retain=True)

    # Met à jour la liste des noeuds connus de l'OTBR
    await run_action("updateDeviceCollectionTask",
                     {"maxAge": int(TOPO_INTERVAL), "maxRetries": 5, "deviceCount": 64, "timeout": 10})
    found = {}
    for d in (await rest("GET", "/api/devices"))["data"]:
        a = d["attributes"]
        iid = a.get("mlEidIid")
        is_br = d["type"] == "threadBorderRouter"
        found[a["extAddress"]] = {
            "name": a["extAddress"],
            # L'OTBR se déclare "router"
            "role": node["state"] if is_br else a.get("role"),
            "border_router": is_br,
            "rloc16": a.get("rloc16"),
            "ml_eid": str(prefix.network_address + int(iid, 16)) if iid else None,
            "parent": None,
            "link": None,
            "neighbors": [],
        }

    # Diagnostic de chaque routeur pour obtenir les voisins et les liens
    current = {node["extAddress"]: found.get(node["extAddress"])}
    for ext, dev in found.items():
        if dev["role"] not in ("router", "leader"):
            continue
        try:
            diag = await diagnostic(ext)
        except Exception as e:
            log("diagnostic", ext, ":", e)
            continue
        current[ext] = dev
        dev["rloc16"] = rloc(diag.get("rloc16", dev["rloc16"]))
        dev["neighbors"] = [{"ext_address": n["extAddress"], "rssi": n.get("averageRssi")}
                            for n in diag.get("routerNeighbors", [])]
        for c in diag.get("children", []):
            child = found.get(c["extAddress"]) or {"name": c["extAddress"], "ml_eid": None,
                                                    "border_router": False, "neighbors": []}
            child.update(role="child", rloc16=rloc(c.get("rloc16")), parent=ext,
                         link={"rssi": c.get("averageRssi")})
            current[c["extAddress"]] = child

    # Met à jour la table locale et publie la topologie sur MQTT
    devices = {k: v for k, v in current.items() if v}
    await publish("bridge/devices", list(devices.values()), retain=True)
    # Publie l'état du pont
    await publish("bridge/state", {"state": "online"}, retain=True)


async def topology_loop():
    """Boucle de rafraîchissement de la topologie."""
    while True:
        try:
            await refresh_topology()
        except Exception as e:
            log("topologie OTBR :", e)
        await asyncio.sleep(TOPO_INTERVAL)


# ---------- CoAP ----------

async def coap_get(address, resource):
    """Récupère la ressource CoAP sur GET coap://[address]/resource et renvoie un JSON, texte ou None si pas de reponse."""
    request = Message(code=GET, uri=f"coap://[{address}]/{resource}")
    try:
        response = await asyncio.wait_for(coap.request(request).response, 8)
    except Exception:
        return None
    text = response.payload.decode(errors="replace").strip()
    # Essaye de parser le JSON, sinon renvoie le texte
    try:
        return json.loads(text)        # {"temperature": ...} ou un simple nombre
    except ValueError:
        return text


async def read_node(dev):
    """Lit toutes les ressources d'un noeud, met à jour sa disponibilité et publie ses valeurs."""
    values = {}
    for r in RESOURCES:
        v = await coap_get(dev["ml_eid"], r)
        if isinstance(v, dict):
            values.update(v)           # Fusionne les clés JSON
        elif v is not None:
            values[r] = v
    # Met à jour la disponibilité de l'appareil
    name = dev["name"]
    is_online = bool(values)
    if online.get(name) != is_online:
        online[name] = is_online
        await publish(f"{name}/availability", {"state": "online" if is_online else "offline"}, retain=True)
    
    # Publie les valeurs avec un horodatage UTC
    if values:
        await publish(name, {**values, "last_seen": datetime.now(timezone.utc).isoformat()})
    return values


async def poll_loop():
    """Interroge périodiquement tous les noeuds pour récupérer leurs valeurs (sauf OTBR)"""
    while True:
        for dev in list(devices.values()):
            # L'OTBR ne porte que l'infrastructure réseau.
            if dev["ml_eid"] and not dev["border_router"]:
                await read_node(dev)
        await asyncio.sleep(POLL_INTERVAL)


async def handle_get(name, raw):
    """Traite les requêtes reçues sur <base>/<noeud>/get : envoie une demande en CoAP et publie le résultat."""
    # Ignore les messages mal formés ou sans request_id
    try:
        request_id = json.loads(raw)["request_id"]
    except (ValueError, KeyError, TypeError):
        return

    # Vérifie que le noeud est connu et interrogeable
    dev = devices.get(name)
    if dev is None or dev["ml_eid"] is None:
        response = {"status": "error", "error": "noeud inconnu"}
    elif dev["border_router"]:
        response = {"status": "error", "error": "border router : pas de capteur"}
    else:
        await publish(f"{name}/get/response", {"request_id": request_id, "status": "sent"})
        values = await read_node(dev)
        response = {"status": "success", "values": values} if values else {"status": "expired"}
    
    # Envoie la réponse
    await publish(f"{name}/get/response", {"request_id": request_id, **response})


# ---------- MQTT ----------

async def mqtt_loop():
    """Maintient la connexion MQTT"""
    global mqtt
    will = aiomqtt.Will(f"{BASE}/bridge/state", json.dumps({"state": "offline"}), qos=1, retain=True)
    failures = 0      # echecs de connexion consecutifs
    while True:
        try:
            async with aiomqtt.Client(
                    os.getenv("MQTT_HOST", "localhost"), int(os.getenv("MQTT_PORT", "1883")),
                    username=os.environ["MQTT_USER"], password=os.environ["MQTT_PASS"],
                    identifier=f"thread-bridge-{uuid.uuid4().hex[:6]}", will=will) as client:
                mqtt = client
                failures = 0
                log("connecte au broker MQTT")
                await publish("bridge/state", {"state": "online"}, retain=True)
                # Écoute les lectures et les traite sans bloquer la boucle MQTT
                await client.subscribe(f"{BASE}/+/get", qos=1)
                async for m in client.messages:
                    name = str(m.topic).split("/")[1]
                    asyncio.create_task(handle_get(name, m.payload))
        except aiomqtt.MqttError as e:
            failures += 1
            log("MQTT :", e, f"- nouvel essai dans 3 s ({failures}/{MAX_FAILURES})")
            if failures >= MAX_FAILURES:
                # le pont partage le reseau de otbr : si otbr a redemarre, ce reseau
                # n'existe plus. On quitte, Docker (restart: unless-stopped) relance
                # le pont dans le nouveau reseau de otbr.
                log("broker injoignable : arret du pont pour etre relance par Docker")
                os._exit(1)
        mqtt = None
        await asyncio.sleep(3)


async def main():
    """Initialise les clients CoAP/HTTP et démarre les boucles du pont"""
    global http, coap
    coap = await Context.create_client_context()
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as http:
        await asyncio.gather(mqtt_loop(), topology_loop(), poll_loop())


if __name__ == "__main__":
    asyncio.run(main())
