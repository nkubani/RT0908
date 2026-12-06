#!/bin/bash

# Ce script permet de configurer le border router et de lancer les noeuds.
# IPv6 sur eth0, reseau Thread "IoTProjet", Border Routing + NAT64, puis noeuds simules.

set -u
ot() { ot-ctl "$@" | tr -d '\r'; }
log() { echo "[setup] $*"; }
rm -f /tmp/thread-ready
GW=$(ip route show default | awk '{print $3; exit}')     # Récupère la passerelle du réseau Docker

log "Attente de otbr-agent..."
for i in $(seq 30); do ot-ctl state >/dev/null 2>&1 && break; sleep 1; done
ot-ctl state >/dev/null 2>&1 || { log "otbr-agent injoignable, redemarrage"; kill -TERM 1; exit 1; }

# Le but est d'avoir une addresse IPv6 sur eth0 pour que le border router puisse communiquer avec le réseau extérieur
log "IPv6 sur eth0 (lien infrastructure du Border Router)" 
sysctl -qw net.ipv6.conf.eth0.disable_ipv6=0
sleep 2
if ! ip -6 addr show eth0 | grep -q fe80; then     # Si pas d'adresse link-local IPv6, on redémarre l'interface
  ip link set eth0 down
  ip link set eth0 up
  sleep 2
fi
ip route replace default via "$GW" dev eth0     # Si eth0 redémarre, on perd la route par défaut, donc on la remet

log "Cree le reseau Thread IoTProjet..."
ot thread stop >/dev/null
if ! ot dataset active | grep -q Done; then    # Si pas de réseau Thread actif, on crée un réseau
  log "  aucun reseau enregistre -> creation du reseau Thread IoTProjet"
  ot dataset init new >/dev/null
  for c in "networkname IoTProjet" "channel 15" "panid 0x1234" "extpanid 1111111122222222"; do
    ot dataset $c >/dev/null
  done
  ot dataset commit active >/dev/null
fi
ot ifconfig up >/dev/null
ot thread start >/dev/null
for i in $(seq 30); do ot state | grep -qE 'leader|router' && break; sleep 1; done

log "Border Routing + NAT64..." # Activation du Border router + NAT64
ot br disable >/dev/null
ot br enable >/dev/null
ot nat64 enable >/dev/null
sleep 10
log "Thread : $(ot state | head -1), BR : $(ot br state | head -1)"

/ot-sim/nodes.sh # Appelle un script qui va créer les noeuds simulés
touch /tmp/thread-ready
