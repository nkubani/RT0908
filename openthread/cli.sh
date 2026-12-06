#!/bin/sh
# Permet de lancer des commandes sur les noeuds. Ex : ./cli.sh 2 "status" ou ./cli.sh 1 "router table"
# id 1 = border router (ot-ctl)
# id 2 = routeur (ot-ftd)
# id 3 = end device 1 (ot-mtd)
# id 4 = end device 2 (ot-mtd)

[ "$1" = 1 ] && exec docker exec otbr ot-ctl $2
docker exec otbr sh -c "n=\$(wc -l < /tmp/node$1.log)
  echo '$2' >> /tmp/node$1.in; sleep 1
  tail -n +\$((n + 1)) /tmp/node$1.log | grep -v -e 'coap set' -e 'coap re'"
