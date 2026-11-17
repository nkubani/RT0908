import asyncio

from coordinator import Coordinator
from model import MEASURES, MEASURES_BY_KEY, to_real
from node import ZigbeeNode


async def main():
    coord = Coordinator("00:12:4b:00:00:00:00:01", pan_id=0x1A62)
    print(f"reseau cree : PAN 0x{coord.pan_id:04X}, canal {coord.channel}, "
          f"coordinateur {coord.ieee} nwk 0x{coord.nwk:04X}")

    nodes = [
        ZigbeeNode("00:12:4b:00:01:a2:b3:c4", "capteur-salon", "router"),
        ZigbeeNode("00:12:4b:00:01:a2:b3:c5", "capteur-cuisine"),
        ZigbeeNode("00:12:4b:00:01:a2:b3:c6", "capteur-garage"),
    ]
    for n in nodes:
        nwk = coord.join(n)
        print(f"join {n.name} -> nwk 0x{nwk:04X}")

    print("\nlecture de toutes les mesures")
    for n in nodes:
        values = {}
        for m in MEASURES:
            res = await coord.read_attributes(n.ieee, m.cluster.cluster_id, [m.attr.id])
            r = res["records"][0]
            values[m.key] = to_real(m.cluster.cluster_id, r["attr_id"], r["value"])
        print(f"  {n.name:<16} {values} lqi={res['lqi']}")

    print("\ntable")
    for row in coord.table():
        print(" ", row)

    print("\nrejoin de capteur-garage")
    garage = nodes[2]
    old = garage.nwk
    coord.join(garage)
    print(f"  nwk 0x{old:04X} -> 0x{garage.nwk:04X}, ieee inchangee {garage.ieee}")
    t = MEASURES_BY_KEY["temperature"]
    res = await coord.read_attributes(garage.ieee, t.cluster.cluster_id, [t.attr.id])
    print("  lecture apres rejoin :", res["status"], res["records"])

    print("\nleave de capteur-cuisine")
    coord.leave(nodes[1].ieee)
    try:
        await coord.read_attributes(nodes[1].ieee, t.cluster.cluster_id, [t.attr.id])
    except KeyError as e:
        print("  ", e)
    print("  noeuds restants :", [r["name"] for r in coord.table()])


asyncio.run(main())