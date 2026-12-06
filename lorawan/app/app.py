"""Service LoRaWAN : provisionnement de ChirpStack puis pont vers le dashboard.

1. Provisionnement (API gRPC de ChirpStack, idempotent a chaque demarrage) :
   mot de passe admin, passerelles, profil d'objet + codec, application, objets
   et cles OTAA (une AppKey aleatoire par objet, conservee dans /data/keys.json).
2. Pont MQTT : ecoute application/<app>/device/+/event/+ (publie par ChirpStack),
   valide les mesures, ecarte les doublons et publie avec le meme schema que
   Zigbee et Thread :
      lorawan/bridge/state | info | devices     (retenus)
      lorawan/<nom>                             mesures + qualite de liaison
      lorawan/<nom>/availability                online / offline (retenu)
      lorawan/<nom>/get  ->  lorawan/<nom>/get/response
   Une lecture est un downlink (port 10) mis en file : classe A, il ne part
   qu'apres le prochain uplink de l'objet, qui repond sur le port 2.
"""
import asyncio
import json
import os
import secrets
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import aiomqtt
import grpc
from chirpstack_api import api, common
from google.protobuf import empty_pb2

BASE = os.getenv("MQTT_BASE_TOPIC", "lorawan")
CS_API = os.getenv("CHIRPSTACK_API", "chirpstack:8080")
ADMIN_PASS = os.environ["CHIRPSTACK_ADMIN_PASS"]
INTERVAL = float(os.getenv("UPLINK_INTERVAL", "60"))
GET_TIMEOUT = float(os.getenv("GET_TIMEOUT", str(2 * INTERVAL + 30)))   # attendre le prochain uplink
NETWORK = json.loads(Path(os.getenv("NETWORK_FILE", "/config/network.json")).read_text())
KEYS_FILE = Path(os.getenv("KEYS_FILE", "/data/keys.json"))
CODEC = Path(__file__).with_name("codec.js").read_text()
APP_NAME, PROFILE_NAME = "supervision", "capteur-classe-A"

# plages valides (sujet du TP) : au-dela, la mesure est rejetee et comptee
RANGES = {"temperature": (-40, 60), "humidity": (0, 100), "pressure": (900, 1100), "battery": (0, 100)}


def log(*a):
    print(*a, flush=True)


def iso(ts=None):
    return datetime.fromtimestamp(ts or time.time(), timezone.utc).isoformat()


# ================================================================ provisionnement

def provision():
    """Cree ou met a jour tout ce dont le reseau a besoin. Renvoie l'id de l'application."""
    channel = grpc.insecure_channel(CS_API)
    internal = api.InternalServiceStub(channel)
    while True:
        try:
            try:
                jwt = internal.Login(api.LoginRequest(email="admin", password=ADMIN_PASS)).jwt
            except grpc.RpcError as e:
                if e.code() == grpc.StatusCode.UNAVAILABLE:
                    raise
                # premier demarrage : compte par defaut admin/admin, on change son mot de passe
                jwt = internal.Login(api.LoginRequest(email="admin", password="admin")).jwt
                auth = [("authorization", f"Bearer {jwt}")]
                user_id = internal.Profile(empty_pb2.Empty(), metadata=auth).user.id
                api.UserServiceStub(channel).UpdatePassword(
                    api.UpdateUserPasswordRequest(user_id=user_id, password=ADMIN_PASS), metadata=auth)
                log("mot de passe admin par defaut remplace")
            break
        except grpc.RpcError as e:
            log("ChirpStack pas pret :", e.code().name, "- nouvel essai dans 3 s")
            time.sleep(3)
    auth = [("authorization", f"Bearer {jwt}")]

    def exists(call, req):
        try:
            call(req, metadata=auth)
            return True
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.NOT_FOUND:
                return False
            raise

    tenant_id = api.TenantServiceStub(channel).List(api.ListTenantsRequest(limit=1), metadata=auth).result[0].id

    gws = api.GatewayServiceStub(channel)
    for g in NETWORK["gateways"]:
        if not exists(gws.Get, api.GetGatewayRequest(gateway_id=g["id"])):
            gws.Create(api.CreateGatewayRequest(gateway=api.Gateway(
                gateway_id=g["id"], name=g["name"], tenant_id=tenant_id, stats_interval=30,
                description="passerelle simulee (UDP Semtech)")), metadata=auth)
            log("passerelle creee :", g["name"], g["id"])

    dps = api.DeviceProfileServiceStub(channel)
    profile = api.DeviceProfile(
        tenant_id=tenant_id, name=PROFILE_NAME, description="capteur temperature/humidite/pression, classe A",
        region=common.Region.Value("EU868"), mac_version=common.MacVersion.Value("LORAWAN_1_0_3"),
        reg_params_revision=common.RegParamsRevision.Value("A"), adr_algorithm_id="default",
        supports_otaa=True, uplink_interval=int(INTERVAL), flush_queue_on_activate=True,
        payload_codec_runtime=api.CodecRuntime.Value("JS"), payload_codec_script=CODEC)
    found = dps.List(api.ListDeviceProfilesRequest(tenant_id=tenant_id, search=PROFILE_NAME, limit=10), metadata=auth)
    match = [p for p in found.result if p.name == PROFILE_NAME]
    if match:
        profile.id = match[0].id
        dps.Update(api.UpdateDeviceProfileRequest(device_profile=profile), metadata=auth)   # codec a jour
    else:
        profile.id = dps.Create(api.CreateDeviceProfileRequest(device_profile=profile), metadata=auth).id
        log("profil cree :", PROFILE_NAME)

    apps = api.ApplicationServiceStub(channel)
    found = apps.List(api.ListApplicationsRequest(tenant_id=tenant_id, search=APP_NAME, limit=10), metadata=auth)
    match = [a for a in found.result if a.name == APP_NAME]
    app_id = match[0].id if match else apps.Create(api.CreateApplicationRequest(application=api.Application(
        tenant_id=tenant_id, name=APP_NAME, description="capteurs LoRaWAN simules")), metadata=auth).id

    # une AppKey aleatoire par objet, generee une fois et jamais versionnee
    keys = json.loads(KEYS_FILE.read_text()) if KEYS_FILE.exists() else {}
    devs = api.DeviceServiceStub(channel)
    for d in NETWORK["devices"]:
        eui = d["dev_eui"]
        keys.setdefault(eui, secrets.token_hex(16))
        if not exists(devs.Get, api.GetDeviceRequest(dev_eui=eui)):
            devs.Create(api.CreateDeviceRequest(device=api.Device(
                dev_eui=eui, name=d["name"], application_id=app_id, device_profile_id=profile.id,
                join_eui=NETWORK["join_eui"], description="objet simule")), metadata=auth)
            log("objet cree :", d["name"], eui)
        # LoRaWAN 1.0.x : ChirpStack range l'AppKey dans le champ nwk_key
        dk = api.DeviceKeys(dev_eui=eui, nwk_key=keys[eui], app_key=keys[eui])
        if exists(devs.GetKeys, api.GetDeviceKeysRequest(dev_eui=eui)):
            devs.UpdateKeys(api.UpdateDeviceKeysRequest(device_keys=dk), metadata=auth)
        else:
            devs.CreateKeys(api.CreateDeviceKeysRequest(device_keys=dk), metadata=auth)
    KEYS_FILE.write_text(json.dumps(keys, indent=2))
    KEYS_FILE.chmod(0o600)
    log(f"provisionnement termine : {len(NETWORK['gateways'])} passerelles, {len(NETWORK['devices'])} objets")
    return app_id


# ================================================================ pont MQTT

class Bridge:
    def __init__(self, app_id):
        self.app_id = app_id
        self.mqtt = None
        self.by_eui = {d["dev_eui"]: d["name"] for d in NETWORK["devices"]}
        self.gw_names = {g["id"]: g["name"] for g in NETWORK["gateways"]}
        self.devices = {d["name"]: {"name": d["name"], "kind": "device", "role": "child", "class": "A",
                                    "dev_eui": d["dev_eui"], "dev_addr": None,
                                    "parent": d["gateways"][0], "gateways": d["gateways"]}
                        for d in NETWORK["devices"]}
        self.last_up = {}                      # nom -> horodatage du dernier uplink
        self.online = {}
        self.seen = deque(maxlen=500)          # (DevEUI, FCnt) deja traites
        self.pending = {}                      # nom -> requete de lecture en cours
        self.stats = {"received": 0, "rejected": 0, "duplicates": 0, "merged": 0, "replayed": 0}

    async def pub(self, topic, payload, retain=False):
        try:
            await self.mqtt.publish(f"{BASE}/{topic}", json.dumps(payload), qos=1, retain=retain)
        except (AttributeError, aiomqtt.MqttError):
            pass

    def topology(self):
        ns = {"name": "chirpstack", "kind": "network_server", "role": "leader"}
        gws = [{"name": g["name"], "kind": "gateway", "role": "router", "gateway_id": g["id"], "parent": "chirpstack"}
               for g in NETWORK["gateways"]]
        return [ns, *gws, *self.devices.values()]

    async def publish_info(self):
        await self.pub("bridge/info", {"network": {
            "region": "EU868", "network_server": "ChirpStack v4", "application": APP_NAME,
            "uplink_interval": f"{INTERVAL:.0f} s", **self.stats}}, retain=True)

    async def set_online(self, name, state):
        if self.online.get(name) != state:
            self.online[name] = state
            await self.pub(f"{name}/availability", {"state": "online" if state else "offline"}, retain=True)

    async def respond(self, name, status, **extra):
        req = self.pending.get(name)
        if req:
            await self.pub(f"{name}/get/response", {"request_id": req["id"], "status": status, **extra})
            if status in ("success", "expired", "error"):
                self.pending.pop(name, None)
                req["timer"].cancel()

    # ------------------------------------------------------------ evenements ChirpStack
    async def on_up(self, ev):
        eui = ev["deviceInfo"]["devEui"]
        name = self.by_eui.get(eui, ev["deviceInfo"].get("deviceName", eui))
        key = (eui, ev.get("fCnt"))
        if key in self.seen:                   # QoS 1 : un meme message peut arriver deux fois
            self.stats["duplicates"] += 1
            return
        self.seen.append(key)
        self.stats["received"] += 1
        rx = sorted(ev.get("rxInfo", []), key=lambda r: r.get("rssi", -999), reverse=True)
        self.stats["merged"] += max(0, len(rx) - 1)   # copies recues par plusieurs passerelles, fusionnees
        self.last_up[name] = time.time()
        await self.set_online(name, True)

        gws = [self.gw_names.get(r["gatewayId"], r["gatewayId"]) for r in rx]
        dev = self.devices.get(name)
        if dev and (dev["gateways"] != gws or dev["dev_addr"] != ev.get("devAddr")):
            dev.update(gateways=gws, parent=gws[0] if gws else None, dev_addr=ev.get("devAddr"))
            await self.pub("bridge/devices", self.topology(), retain=True)

        values = ev.get("object") or {}
        bad = {k: values[k] for k, (lo, hi) in RANGES.items()
               if k in values and not (isinstance(values[k], (int, float)) and lo <= values[k] <= hi)}
        if bad or not values:
            self.stats["rejected"] += 1
            log(f"mesure rejetee {name} FCnt {ev.get('fCnt')} : {bad or 'pas de donnees decodees'}")
            await self.publish_info()
            return
        lora = ev.get("txInfo", {}).get("modulation", {}).get("lora", {})
        measures = {k: values[k] for k in RANGES}
        await self.pub(name, {
            **measures,
            "rssi": rx[0].get("rssi") if rx else None, "snr": rx[0].get("snr") if rx else None,
            "sf": lora.get("spreadingFactor"), "f_cnt": ev.get("fCnt"), "gateways": gws,
            "last_seen": ev.get("time") or iso()})
        if values.get("reply") and name in self.pending:
            await self.respond(name, "success", values=measures)
        await self.publish_info()

    async def on_event(self, topic, raw):
        kind = topic.rsplit("/", 1)[-1]
        try:
            ev = json.loads(raw)
        except ValueError:
            return
        if kind == "up":
            await self.on_up(ev)
        elif kind == "join":
            name = self.by_eui.get(ev["deviceInfo"]["devEui"])
            if name in self.devices:
                self.devices[name]["dev_addr"] = ev.get("devAddr")
                log(f"{name} active (OTAA), DevAddr {ev.get('devAddr')}")
                await self.pub("bridge/devices", self.topology(), retain=True)
        elif kind == "log" and ev.get("code", "").startswith("UPLINK_F_CNT"):
            # trame rejouee ou compteur revenu en arriere : rejetee par ChirpStack (anti-rejeu)
            self.stats["replayed"] += 1
            log(f"trame rejetee par ChirpStack ({ev['code']}) : {ev['deviceInfo'].get('deviceName')} "
                f"FCnt {ev.get('context', {}).get('f_cnt_up')}")
            await self.publish_info()
        elif kind == "txack":
            # le downlink est parti vers l'objet dans sa fenetre RX : on attend sa reponse
            await self.respond(self.by_eui.get(ev["deviceInfo"]["devEui"]), "pending", reason="delivered")

    # ------------------------------------------------------------ lecture a la demande
    async def on_get(self, name, raw):
        try:
            request_id = str(json.loads(raw)["request_id"])[:64]
        except (ValueError, KeyError, TypeError):
            return
        dev = self.devices.get(name)
        if dev is None:
            await self.pub(f"{name}/get/response", {"request_id": request_id, "status": "error", "error": "noeud inconnu"})
            return
        if name in self.pending:                       # une seule lecture a la fois par objet
            self.pending[name]["timer"].cancel()

        async def expire():
            await asyncio.sleep(GET_TIMEOUT)
            await self.respond(name, "expired", timeout=GET_TIMEOUT)
        self.pending[name] = {"id": request_id, "timer": asyncio.create_task(expire())}
        await self.mqtt.publish(
            f"application/{self.app_id}/device/{dev['dev_eui']}/command/down",
            json.dumps({"devEui": dev["dev_eui"], "confirmed": False, "fPort": 10, "data": "AQ=="}), qos=1)
        # classe A : en file chez ChirpStack jusqu'au prochain uplink de l'objet
        await self.respond(name, "sent", reason="queued until next uplink")

    # ------------------------------------------------------------ boucles
    async def watchdog(self):
        """Hors ligne si aucun uplink depuis 3 intervalles."""
        n = 0
        while True:
            for name in self.devices:
                last = self.last_up.get(name)
                if last and time.time() - last > 3 * INTERVAL:
                    await self.set_online(name, False)
            if n % 6 == 0:   # ecrase un eventuel "offline" (LWT) arrive apres coup
                await self.pub("bridge/state", {"state": "online"}, retain=True)
            n += 1
            await asyncio.sleep(10)

    async def run(self):
        will = aiomqtt.Will(f"{BASE}/bridge/state", json.dumps({"state": "offline"}), qos=1, retain=True)
        asyncio.create_task(self.watchdog())
        while True:
            try:
                async with aiomqtt.Client(os.getenv("MQTT_HOST", "mqtt"), int(os.getenv("MQTT_PORT", "1883")),
                                          username=os.environ["MQTT_USER"], password=os.environ["MQTT_PASS"],
                                          identifier=f"lorawan-bridge-{uuid.uuid4().hex[:6]}", will=will) as c:
                    self.mqtt = c
                    log("connecte au broker MQTT")
                    await self.pub("bridge/state", {"state": "online"}, retain=True)
                    await self.pub("bridge/devices", self.topology(), retain=True)
                    await self.publish_info()
                    await c.subscribe(f"application/{self.app_id}/device/+/event/+", qos=1)
                    await c.subscribe(f"{BASE}/+/get", qos=1)
                    async for m in c.messages:
                        topic = str(m.topic)
                        if topic.startswith(f"{BASE}/"):
                            asyncio.create_task(self.on_get(topic.split("/")[1], m.payload))
                        else:
                            await self.on_event(topic, m.payload)
            except aiomqtt.MqttError as e:
                log("MQTT :", e, "- nouvel essai dans 3 s")
            self.mqtt = None
            await asyncio.sleep(3)


if __name__ == "__main__":
    app_id = provision()
    asyncio.run(Bridge(app_id).run())
