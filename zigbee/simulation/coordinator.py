import asyncio
import random
import time

import zigpy.types as t

import zcl_frames
from model import ENDPOINT, MEASURES_BY_ATTR, MEASURES_BY_KEY, to_real

NWK_COORDINATOR = 0x0000
NWK_MIN, NWK_MAX = 0x0001, 0xFFF7   # 0xFFF8-0xFFFF reserves (broadcast)


class DeviceEntry:
    def __init__(self, node, nwk):
        self.node = node
        self.nwk = nwk
        self.joined_at = time.time()
        self.last_seen = None
        self.lqi = None
        self.state = {}


class Coordinator:
    def __init__(self, ieee, pan_id, channel=15):
        self.ieee = t.EUI64.convert(ieee)
        self.nwk = NWK_COORDINATOR
        self.pan_id = pan_id
        self.channel = channel
        self.devices = {}       # ieee -> DeviceEntry
        self.by_nwk = {}        # nwk -> ieee
        self._tsn = 0
        self.on_state = None      # callback(entry) appele a chaque mise a jour
        self.on_join = None       # callback(entry)
        self.on_leave = None      # callback(entry)
        self._flush = {}          # ieee -> publication differee

    def _next_tsn(self):
        self._tsn = (self._tsn + 1) % 256
        return self._tsn

    def _new_nwk(self):
        # adressage stochastique : tirage aleatoire, on retire si deja pris
        while True:
            nwk = random.randint(NWK_MIN, NWK_MAX)
            if nwk not in self.by_nwk:
                return nwk

    def join(self, node):
        old = self.devices.get(node.ieee)
        if old is not None:
            # rejoin : nouvelle adresse NWK, l'IEEE ne change pas
            del self.by_nwk[old.nwk]
        nwk = self._new_nwk()
        node.nwk = nwk
        self.devices[node.ieee] = DeviceEntry(node, nwk)
        self.by_nwk[nwk] = node.ieee
        if self.on_join:
            self.on_join(self.devices[node.ieee])
        return nwk

    def leave(self, ieee):
        ieee = t.EUI64.convert(str(ieee))
        entry = self.devices.pop(ieee, None)
        if entry:
            del self.by_nwk[entry.nwk]
            entry.node.nwk = None
            if self.on_leave:
                self.on_leave(entry)

    def resolve(self, ieee):
        entry = self.devices.get(t.EUI64.convert(str(ieee)))
        if entry is None:
            raise KeyError(f"{ieee} inconnu")
        return entry

    async def _radio_send(self, nwk, cluster_id, frame, on_pending=None):
        # simulation du lien radio : on adresse le noeud par son NWK
        ieee = self.by_nwk.get(nwk)
        if ieee is None:
            return None, None
        node = self.devices[ieee].node
        while True:
            await asyncio.sleep(random.uniform(0.01, 0.05))
            rsp = node.handle_zcl(ENDPOINT, cluster_id, frame)
            if rsp is not None:
                return rsp, random.randint(120, 255)
            # pas de reponse : le noeud dort. Comme le parent Zigbee, on garde
            # la trame et on la redonne au noeud a son prochain reveil
            if on_pending:
                on_pending()
                on_pending = None
            await node.wake_event.wait()

    async def read_attributes(self, ieee, cluster_id, attr_ids, timeout=2.0,
                              on_pending=None):
        entry = self.resolve(ieee)
        tsn = self._next_tsn()
        frame = zcl_frames.build_read_request(tsn, attr_ids)
        try:
            rsp, lqi = await asyncio.wait_for(
                self._radio_send(entry.nwk, cluster_id, frame, on_pending), timeout)
        except asyncio.TimeoutError:
            return {"status": "TIMEOUT", "tsn": tsn}
        if rsp is None:
            return {"status": "TIMEOUT", "tsn": tsn}

        result = zcl_frames.parse_response(rsp)
        if result["tsn"] != tsn:
            raise RuntimeError(f"tsn {result['tsn']} recu, {tsn} attendu")
        entry.last_seen = time.time()
        entry.lqi = lqi
        result["status"] = "OK"
        result["lqi"] = lqi
        return result

    async def read_measures(self, ieee, keys, on_pending=None):
        # une lecture par cluster, retourne {cle: valeur reelle}
        entry = self.resolve(ieee)
        values = {}
        for key in keys:
            m = MEASURES_BY_KEY[key]
            res = await self.read_attributes(ieee, m.cluster.cluster_id, [m.attr.id],
                                             timeout=None, on_pending=on_pending)
            on_pending = None
            if res["status"] != "OK":
                raise asyncio.TimeoutError()
            r = res["records"][0]
            if r["status"] != "SUCCESS":
                raise RuntimeError(f"{key} : {r['status']}")
            values[key] = to_real(m.cluster.cluster_id, r["attr_id"], r["value"])
        entry.state.update(values)
        return values, entry.lqi

    async def receive(self, nwk, cluster_id, frame):
        # trame montante envoyee spontanement par un noeud (reporting)
        ieee = self.by_nwk.get(nwk)
        if ieee is None:
            return
        entry = self.devices[ieee]
        msg = zcl_frames.parse_response(frame)
        if msg["type"] != "report":
            return
        for r in msg["records"]:
            m = MEASURES_BY_ATTR.get((cluster_id, r["attr_id"]))
            if m:
                entry.state[m.key] = to_real(cluster_id, r["attr_id"], r["value"])
        entry.last_seen = time.time()
        entry.lqi = random.randint(120, 255)
        # un noeud envoie une trame par cluster : on regroupe les trames
        # recues dans les 200 ms en une seule publication
        if self.on_state and ieee not in self._flush:
            loop = asyncio.get_running_loop()
            self._flush[ieee] = loop.call_later(0.2, self._publish_state, ieee)

    def _publish_state(self, ieee):
        self._flush.pop(ieee, None)
        entry = self.devices.get(ieee)
        if entry and self.on_state:
            self.on_state(entry)

    def table(self):
        return [{
            "ieee": str(ieee),
            "nwk": f"0x{e.nwk:04X}",
            "name": e.node.name,
            "role": e.node.role,
            "lqi": e.lqi,
        } for ieee, e in self.devices.items()]