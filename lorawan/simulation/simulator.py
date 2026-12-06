"""Simulation radio LoRaWAN : passerelles (protocole UDP Semtech) et objets de classe A.

- Chaque passerelle parle au ChirpStack Gateway Bridge comme un packet forwarder
  reel : PUSH_DATA (rxpk), PULL_DATA (keep-alive), PULL_RESP (txpk) -> TX_ACK.
- Chaque objet s'active en OTAA puis emet ses mesures (port 1) a intervalle regulier.
  Une trame est entendue par toutes les passerelles a portee : ChirpStack dedoublonne.
- Classe A : un downlink n'arrive qu'apres un uplink. Une demande de lecture
  (port 10) declenche une reponse (port 2).

Signaux pour les scenarios de robustesse :
  SIGUSR1  rejoue la derniere trame du premier objet (rejet attendu : FCnt deja vu)
  SIGUSR2  arrete / relance l'emission du deuxieme objet (etat perdu puis en ligne)
"""
import asyncio
import base64
import json
import logging
import os
import random
import secrets
import signal
import struct
import time
from datetime import datetime, timezone
from pathlib import Path

import lorawan

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("sim")

BRIDGE_HOST, BRIDGE_PORT = os.getenv("GATEWAY_BRIDGE", "gateway-bridge:1700").split(":")
INTERVAL = float(os.getenv("UPLINK_INTERVAL", "60"))
OUT_OF_RANGE = float(os.getenv("OUT_OF_RANGE_RATE", "0.03"))   # mesures aberrantes volontaires
NETWORK = json.loads(Path(os.getenv("NETWORK_FILE", "/config/network.json")).read_text())
KEYS_FILE = Path(os.getenv("KEYS_FILE", "/data/keys.json"))
CHANNELS = [868.1, 868.3, 868.5]


def now_iso():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class Gateway(asyncio.DatagramProtocol):
    """Packet forwarder Semtech UDP (protocole v2)."""

    def __init__(self, sim, name, eui):
        self.sim, self.name, self.eui = sim, name, bytes.fromhex(eui)
        self.transport = None
        self.stats = {"rxnb": 0, "txnb": 0}

    def send(self, ident, body=b"", token=None):
        token = token or secrets.token_bytes(2)
        if self.transport:
            self.transport.sendto(b"\x02" + token + bytes([ident]) + self.eui + body)

    def push(self, phy, freq, sf, rssi, snr):
        rxpk = {"time": now_iso(), "tmst": int(time.monotonic() * 1e6) & 0xFFFFFFFF,
                "chan": CHANNELS.index(freq), "rfch": 0, "freq": freq, "stat": 1, "modu": "LORA",
                "datr": f"SF{sf}BW125", "codr": "4/5", "rssi": rssi, "lsnr": snr,
                "size": len(phy), "data": base64.b64encode(phy).decode()}
        self.stats["rxnb"] += 1
        self.send(0x00, json.dumps({"rxpk": [rxpk]}).encode())

    def datagram_received(self, data, addr):
        if len(data) < 4 or data[3] != 0x03:          # seul PULL_RESP nous interesse
            return
        txpk = json.loads(data[4:])["txpk"]
        self.stats["txnb"] += 1
        # accuse la prise en charge du downlink (TX_ACK) puis "emet" vers les objets
        self.send(0x05, json.dumps({"txpk_ack": {"error": "NONE"}}).encode(), token=data[1:3])
        self.sim.downlink(self, base64.b64decode(txpk["data"]))

    async def run(self):
        loop = asyncio.get_running_loop()
        while True:
            try:
                self.transport, _ = await loop.create_datagram_endpoint(
                    lambda: self, remote_addr=(BRIDGE_HOST, int(BRIDGE_PORT)))
                break
            except OSError as e:
                log.warning("%s : gateway bridge injoignable (%s), nouvel essai", self.name, e)
                await asyncio.sleep(3)
        log.info("%s (%s) connectee a %s:%s", self.name, self.eui.hex(), BRIDGE_HOST, BRIDGE_PORT)
        n = 0
        while True:
            self.send(0x02)                            # PULL_DATA : ouvre le chemin descendant
            if n % 3 == 0:                             # statistiques toutes les 30 s
                stat = {"time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S GMT"),
                        "rxnb": self.stats["rxnb"], "rxok": self.stats["rxnb"], "rxfw": self.stats["rxnb"],
                        "ackr": 100.0, "dwnb": self.stats["txnb"], "txnb": self.stats["txnb"]}
                self.send(0x00, json.dumps({"stat": stat}).encode())
            n += 1
            await asyncio.sleep(10)


class Node:
    """Objet LoRaWAN de classe A, active en OTAA."""

    def __init__(self, sim, cfg, app_key):
        self.sim, self.name, self.cfg = sim, cfg["name"], cfg
        self.dev_eui = bytes.fromhex(cfg["dev_eui"])
        self.app_key = bytes.fromhex(app_key)
        self.session = None
        self.joining = None          # DevNonce en attente de Join Accept
        self.joined = asyncio.Event()
        self.wake = asyncio.Event()
        self.reply, self.ack, self.enabled = False, False, True
        self.last_phy = None
        self.m = {"temperature": random.uniform(15, 25), "humidity": random.uniform(40, 60),
                  "pressure": random.uniform(1005, 1020), "battery": random.uniform(80, 100)}

    def transmit(self, phy):
        freq = random.choice(CHANNELS)
        for gw_name in self.cfg["gateways"]:
            gw = self.sim.gateways[gw_name]
            rssi = round(self.cfg["rssi"] + random.gauss(0, 3) - (6 if gw_name != self.cfg["gateways"][0] else 0))
            snr = round(max(-20.0, min(12.0, (rssi + 120) / 4 + random.gauss(0, 1))), 1)
            gw.push(phy, freq, self.cfg["sf"], rssi, snr)

    def measures(self):
        m = self.m
        m["temperature"] += random.gauss(0, 0.3)
        m["humidity"] = min(100, max(0, m["humidity"] + random.gauss(0, 1)))
        m["pressure"] = min(1100, max(900, m["pressure"] + random.gauss(0, 0.5)))
        m["battery"] = max(0, m["battery"] - random.uniform(0, 0.1))
        t, h = m["temperature"], m["humidity"]
        if random.random() < OUT_OF_RANGE:             # capteur defaillant : valeur hors plage
            t = random.choice([85.0, -55.0])
        # temperature int16 (0,01 C), humidite uint16 (0,01 %), pression uint16 (0,1 hPa), batterie uint8 (%)
        return struct.pack(">hHHB", round(t * 100), round(h * 100), round(m["pressure"] * 10), round(m["battery"]))

    def on_downlink(self, frame):
        if frame["confirmed"]:
            self.ack = True
        if frame["fport"] == 10:                       # demande de lecture
            log.info("%s : demande de lecture recue, reponse immediate", self.name)
            self.reply = True
            self.wake.set()

    async def join(self):
        while not self.joined.is_set():
            self.joining = random.randrange(0x10000)
            self.transmit(lorawan.join_request(self.app_key, bytes.fromhex(NETWORK["join_eui"]),
                                               self.dev_eui, self.joining))
            log.info("%s : Join Request (DevNonce %04x)", self.name, self.joining)
            try:
                await asyncio.wait_for(self.joined.wait(), 10)
            except asyncio.TimeoutError:
                await asyncio.sleep(random.uniform(5, 15))

    async def run(self):
        await asyncio.sleep(random.uniform(1, 8))      # pas tous en meme temps
        await self.join()
        log.info("%s : active, DevAddr %s", self.name, self.session.dev_addr.hex())
        while True:
            if self.enabled:
                port = 2 if self.reply else 1
                self.reply = False
                s = self.session
                self.last_phy = lorawan.data_up(s, port, self.measures(), ack=self.ack)
                self.ack = False
                self.transmit(self.last_phy)
                log.info("%s : uplink FCnt %d port %d", self.name, s.fcnt_up, port)
                s.fcnt_up += 1
            self.wake.clear()
            try:   # attente jusqu'au prochain envoi, ou plus tot si une lecture est demandee
                await asyncio.wait_for(self.wake.wait(), INTERVAL * random.uniform(0.9, 1.1))
                await asyncio.sleep(2)
            except asyncio.TimeoutError:
                pass


class Simulator:
    def __init__(self, keys):
        self.gateways = {g["name"]: Gateway(self, g["name"], g["id"]) for g in NETWORK["gateways"]}
        self.nodes = [Node(self, d, keys[d["dev_eui"]]) for d in NETWORK["devices"]]

    def downlink(self, gw, phy):
        """Un downlink "emis" par une passerelle atteint l'objet concerne."""
        if phy[0] == 0x20:                             # Join Accept : chiffre avec l'AppKey de l'objet
            for n in self.nodes:
                if n.joining is not None and (s := lorawan.join_accept(n.app_key, phy, n.joining)):
                    n.session, n.joining = s, None
                    n.joined.set()
                    return
            return
        addr = lorawan.dev_addr_of(phy)
        for n in self.nodes:
            if n.session and n.session.dev_addr == addr:
                if frame := lorawan.data_down(n.session, phy):
                    n.on_downlink(frame)
                else:
                    log.warning("%s : downlink rejete (MIC invalide)", n.name)
                return

    def replay(self):
        n = self.nodes[0]
        if n.last_phy:
            log.warning("SCENARIO rejeu : %s renvoie sa derniere trame (FCnt %d)", n.name, n.session.fcnt_up - 1)
            n.transmit(n.last_phy)

    def toggle(self):
        n = self.nodes[1]
        n.enabled = not n.enabled
        log.warning("SCENARIO arret : %s %s", n.name, "relance" if n.enabled else "arrete")

    async def run(self):
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGUSR1, self.replay)
        loop.add_signal_handler(signal.SIGUSR2, self.toggle)
        await asyncio.gather(*(g.run() for g in self.gateways.values()), *(n.run() for n in self.nodes))


async def main():
    # les cles sont generees et enregistrees dans ChirpStack par le service lorawan
    while not KEYS_FILE.exists():
        log.info("en attente des cles (%s)", KEYS_FILE)
        await asyncio.sleep(3)
    await Simulator(json.loads(KEYS_FILE.read_text())).run()


if __name__ == "__main__":
    asyncio.run(main())
