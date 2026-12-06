#!/usr/bin/env python3
"""Capteur simule d'un noeud Thread (python 3.6 de l'image OTBR).

Ecrit periodiquement sur stdout (branche sur l'entree de ot-cli-ftd) :
    coap set {"temperature":21.84,"humidity":47.3,"pressure":1012.6,"battery":87}
La CLI sert ce contenu sur la ressource CoAP "sensors" (GET coap://[ML-EID]/sensors).

Usage : python sensor.py <id du noeud> <period>
      : <period> = periode en seconde (defaut : 10s)

Simulation d'une piece avec generation de mesure aléatoire selon ces critères :
  - temperature : 15 a 30 °C ;
  - humidite    : 0-100 % ;
  - pression    : 900-1100 hPa ;
  - batterie    : 0-100 %, déchargement continue simulée (~12h a 20°C puis remise a 100%, ne reflète pas des conditions réelles).
"""
import json
import math
import random
import sys
import time

PERIOD = float(sys.argv[2]) if len(sys.argv) > 2 else 10.0
DRAIN = 100 / (12 * 3600)          # % de charge par seconde : pile vide en ~12 h a 20 °C

rng = random.Random()              # graine aleatoire differente pour chaque noeud
setpoint = rng.uniform(19.0, 24.0)               # consigne de la piece
temp = setpoint + rng.uniform(-1, 1)
dew_target = setpoint - rng.uniform(8.0, 12.0)   # air "normal" : 45 a 60 % d'humidite
dew = dew_target
weather = rng.uniform(1005.0, 1020.0)            # pression liee a la meteo
charge = rng.uniform(55.0, 100.0)


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def relative_humidity(t, td):
    """Formule de Magnus : humidite relative (%) a partir de la temperature et du point de rosee."""
    a, b = 17.625, 243.04
    return 100 * math.exp(a * td / (b + td) - a * t / (b + t))


while True:
    # temperature
    temp = clamp(temp + 0.05 * (setpoint - temp) + rng.gauss(0, 0.15), 15.0, 30.0)

    # vapeur d'eau
    dew = min(dew + 0.02 * (dew_target - dew) + rng.gauss(0, 0.05), temp)
    humidity = clamp(relative_humidity(temp, dew), 0.0, 100.0)

    # pression
    weather += 0.01 * (1013.0 - weather) + rng.gauss(0, 0.05)
    pressure = clamp(weather - 0.3 * (temp - setpoint), 900.0, 1100.0)

    # batterie
    charge -= PERIOD * DRAIN * max(0.5, 1 + 0.03 * (temp - 20))
    if charge <= 0:
        charge = 100.0
    battery = clamp(charge - 0.5 * max(0.0, 20 - temp), 0.0, 100.0)

    values = {"temperature": round(temp, 2), "humidity": round(humidity, 1),
              "pressure": round(pressure, 1), "battery": int(round(battery))}
    print("coap set " + json.dumps(values, separators=(",", ":")), flush=True)
    time.sleep(PERIOD)
