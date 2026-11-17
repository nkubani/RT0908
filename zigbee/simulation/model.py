from dataclasses import dataclass

from zigpy.zcl.clusters.general import Basic, PowerConfiguration
from zigpy.zcl.clusters.measurement import (
    PressureMeasurement,
    RelativeHumidity,
    TemperatureMeasurement,
)

ENDPOINT = 1
PROFILE_HA = 0x0104

CLUSTERS = [Basic, PowerConfiguration, TemperatureMeasurement,
            RelativeHumidity, PressureMeasurement]
CLUSTERS_BY_ID = {c.cluster_id: c for c in CLUSTERS}


@dataclass
class Measure:
    key: str
    cluster: type
    attr_name: str
    scale: float
    unit: str
    initial: int
    step: int
    raw_min: int
    raw_max: int

    @property
    def attr(self):
        return getattr(self.cluster.AttributeDefs, self.attr_name)


# valeurs brutes ZCL, reel = brut * scale
MEASURES = [
    Measure("temperature", TemperatureMeasurement, "measured_value",
            0.01, "°C", 2000, 20, -4000, 6000),      # int16, 0.01 °C
    Measure("humidity", RelativeHumidity, "measured_value",
            0.01, "%", 5000, 50, 0, 10000),          # uint16, 0.01 %
    Measure("pressure", PressureMeasurement, "measured_value",
            1.0, "hPa", 1013, 1, 900, 1100),         # int16, 0.1 kPa
    Measure("battery", PowerConfiguration, "battery_percentage_remaining",
            0.5, "%", 200, 1, 0, 200),               # uint8, 0.5 %
]
MEASURES_BY_KEY = {m.key: m for m in MEASURES}
MEASURES_BY_ATTR = {(m.cluster.cluster_id, m.attr.id): m for m in MEASURES}


def to_real(cluster_id, attr_id, raw):
    m = MEASURES_BY_ATTR.get((cluster_id, attr_id))
    if m is None:
        return raw
    return round(int(raw) * m.scale, 2)