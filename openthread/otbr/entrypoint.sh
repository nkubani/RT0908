#!/bin/bash
# Point d'entrée du conteneur OTBR.
# Conserve le fonctionnement natif de l'image tout en permettant la configuration du réseau Thread et la création des noeuds simulés.

# Démarre l'OTBR natif en arrière plan
/app/etc/docker/test/docker_entrypoint.sh "$@" &
OTBR=$!

# Relaie SIGTERM et SIGINT au processus OTBR
trap 'kill -TERM $OTBR; wait $OTBR; exit 0' TERM INT

# Appelle le script de configuration du réseau Thread
/ot-sim/setup.sh &

# Maintient le conteneur actif tant que l'OTBR tourne
wait $OTBR
