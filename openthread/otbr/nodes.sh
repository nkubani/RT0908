#!/bin/sh

# Déploie la topologie Thread : 1 routeur FTD (id 2) + 2 enfants MTD (id 3 et 4)
# Childmax a 1 sur l'OTBR et le routeur pour forcer 1 enfant par parent
# Chaque noeud rejoint le dataset actif de l'OTBR et expose la ressource CoAP "sensors"

ot() { ot-ctl "$@" | tr -d '\r'; }
log() { echo "[nodes] $*"; }
DATASET=$(ot dataset active -x | head -1)

node() {  # Lance un nœud simulé : node <ftd|mtd> <id> (les options routeur ne s'appliquent qu'aux FTD)
  : > /tmp/node$2.in
  setsid sh -c "{ echo 'dataset set active $DATASET'; echo childmax 1; echo routerselectionjitter 1; echo childtimeout 30
      echo ifconfig up; echo thread start; echo coap start; echo coap resource sensors
      tail -f /tmp/node$2.in &    # commandes envoyees par cli.sh
      exec python3 /ot-sim/sensor.py $2 10
    } | /ot-sim/bin/ot-cli-$1 $2 > /tmp/node$2.log 2>&1" &
}

pkill -9 -f '/ot-sim/bin/ot-cli|/ot-sim/sensor.py|tail -f /tmp/node' 2>/dev/null     # Arrête les anciens noeuds
sleep 1
# Childmax n'est accepté que si l'OTBR n'a plus aucun enfant
log "Attente que l'OTBR n'ait plus d'enfant..."
for i in $(seq 60); do ot childmax 1 | grep -q Done && break; sleep 5; done
node ftd 2
log "Attente du routeur..."
for i in $(seq 30); do
  n=$(wc -l < /tmp/node2.log)
  echo state >> /tmp/node2.in
  sleep 2
  tail -n +"$((n + 1))" /tmp/node2.log | tr -d '\r' | grep -qx 'router' && break
done
log "Application de childmax 1 sur le routeur..."
for i in $(seq 20); do
  n=$(wc -l < /tmp/node2.log)
  printf 'childmax 1\nchildmax\n' >> /tmp/node2.in
  sleep 2
  tail -n +"$((n + 1))" /tmp/node2.log | tr -d '\r' | grep -qx '1' && break
  sleep 3
done
node mtd 3; sleep 5    # 1er enfant : attribuer a l'OTBR ou au routeur
node mtd 4             # 2e enfant  : attribuer au parent libre
log "Noeuds 2 (routeur), 3 et 4 (enfants) lancés"
