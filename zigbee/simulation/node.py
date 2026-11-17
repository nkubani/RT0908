import asyncio
import logging
import random

import zigpy.types as t
import zigpy.zcl.foundation as f
from zigpy.zcl.clusters.general import Basic

import zcl_frames
from model import CLUSTERS, CLUSTERS_BY_ID, ENDPOINT, MEASURES

log = logging.getLogger("node")


class ZigbeeNode:
    def __init__(self, ieee, name, role="end_device", sleepy=False,
                 sleep_s=20.0, awake_s=3.0):
        self.ieee = t.EUI64.convert(ieee)
        self.nwk = None
        self.name = name
        self.role = role
        self.sleepy = sleepy and role == "end_device"   # un routeur ne dort jamais
        self.sleep_s = sleep_s
        self.awake_s = awake_s
        self.awake = not self.sleepy
        self.wake_event = asyncio.Event()
        if self.awake:
            self.wake_event.set()
        self._tsn = 0

        # {cluster_id: {attr_id: valeur brute}}
        self.values = {c.cluster_id: {} for c in CLUSTERS}
        self._set(Basic, "manufacturer", "URCA-Sim")
        self._set(Basic, "model", "THP-Sensor")
        for m in MEASURES:
            self._set(m.cluster, m.attr_name, m.initial)

    def _set(self, cluster, attr_name, raw):
        attr = getattr(cluster.AttributeDefs, attr_name)
        self.values[cluster.cluster_id][attr.id] = raw

    def handle_zcl(self, endpoint, cluster_id, data):
        if not self.awake:
            return None             # radio coupee : la trame est perdue
        hdr, attr_ids = zcl_frames.parse_request(data)

        if endpoint != ENDPOINT or cluster_id not in CLUSTERS_BY_ID:
            return zcl_frames.build_default_response(
                hdr.tsn, hdr.command_id, f.Status.UNSUPPORTED_CLUSTER)

        cluster = CLUSTERS_BY_ID[cluster_id]
        records = []
        for aid in attr_ids:
            if aid not in self.values[cluster_id]:
                records.append(f.ReadAttributeRecord(
                    attrid=aid, status=f.Status.UNSUPPORTED_ATTRIBUTE))
                continue
            attr_def = cluster.attributes[aid]
            raw = self.values[cluster_id][aid]
            records.append(f.ReadAttributeRecord(
                attrid=aid, status=f.Status.SUCCESS,
                value=f.TypeValue(type=attr_def.zcl_type, value=attr_def.type(raw))))
        return zcl_frames.build_read_response(hdr.tsn, records)

    def update_measurements(self):
        for m in MEASURES:
            cur = self.values[m.cluster.cluster_id][m.attr.id]
            if m.key == "battery":
                new = cur - 1 if random.random() < 0.1 else cur
            else:
                new = cur + random.randint(-m.step, m.step)
            self.values[m.cluster.cluster_id][m.attr.id] = max(m.raw_min, min(m.raw_max, new))

    def _next_tsn(self):
        self._tsn = (self._tsn + 1) % 256
        return self._tsn

    def build_reports(self):
        # une trame Report Attributes par cluster de mesure
        frames = []
        for m in MEASURES:
            cid = m.cluster.cluster_id
            attr_def = m.attr
            raw = self.values[cid][attr_def.id]
            frame = zcl_frames.build_report(
                self._next_tsn(), [(attr_def.id, attr_def.zcl_type, attr_def.type(raw))])
            frames.append((cid, frame))
        return frames

    async def _report(self, uplink):
        if self.nwk is not None:
            self.update_measurements()
            for cid, frame in self.build_reports():
                await uplink(self.nwk, cid, frame)

    async def run(self, uplink, interval):
        if self.sleepy:
            await self._run_sleepy(uplink)
        await asyncio.sleep(random.uniform(0, interval))
        while True:
            await self._report(uplink)
            await asyncio.sleep(interval * random.uniform(0.9, 1.1))

    async def _run_sleepy(self, uplink):
        # cycle d'un end device sur pile : reveil, report, fenetre d'ecoute, sommeil
        await asyncio.sleep(random.uniform(0, self.sleep_s))
        while True:
            self.awake = True
            self.wake_event.set()
            log.info("%s reveil", self.name)
            await self._report(uplink)
            await asyncio.sleep(self.awake_s)
            self.awake = False
            self.wake_event.clear()
            log.info("%s sommeil (%.0f s)", self.name, self.sleep_s)
            await asyncio.sleep(self.sleep_s)

    def __repr__(self):
        nwk = "aucune" if self.nwk is None else f"0x{self.nwk:04X}"
        sleepy = " sleepy" if self.sleepy else ""
        return f"<{self.name} ieee={self.ieee} nwk={nwk} {self.role}{sleepy}>"