import zcl_frames
from model import CLUSTERS, ENDPOINT, MEASURES, to_real
from node import ZigbeeNode

n = ZigbeeNode("00:12:4b:00:01:a2:b3:c4", "capteur-salon")
print(n)

print("\nendpoint 1 :")
for c in CLUSTERS:
    print(f"  cluster 0x{c.cluster_id:04X} {c.__name__}")
    for aid, raw in n.values[c.cluster_id].items():
        a = c.attributes[aid]
        print(f"    attr 0x{aid:04X} {a.name:<30} {a.zcl_type.name:<7} brut={raw!s:<10}"
              f" reel={to_real(c.cluster_id, aid, raw)}")

print("\nlecture temperature")
temp = MEASURES[0]
req = zcl_frames.build_read_request(tsn=1, attr_ids=[temp.attr.id])
print("req :", req.hex(" "))
rsp = n.handle_zcl(ENDPOINT, temp.cluster.cluster_id, req)
print("rsp :", rsp.hex(" "))
dec = zcl_frames.parse_response(rsp)
print(dec)
r = dec["records"][0]
print(to_real(temp.cluster.cluster_id, r["attr_id"], r["value"]), temp.unit)

print("\nattribut absent")
rsp = n.handle_zcl(ENDPOINT, temp.cluster.cluster_id, zcl_frames.build_read_request(2, [0x0099]))
print(zcl_frames.parse_response(rsp))

print("\ncluster absent (0x0006)")
rsp = n.handle_zcl(ENDPOINT, 0x0006, zcl_frames.build_read_request(3, [0x0000]))
print(zcl_frames.parse_response(rsp))

print("\nevolution")
for _ in range(5):
    n.update_measurements()
    print({m.key: to_real(m.cluster.cluster_id, m.attr.id,
                          n.values[m.cluster.cluster_id][m.attr.id]) for m in MEASURES})