# Plateforme de supervision IoT (Zigbee / Thread / LoRaWAN)

## Projet RT0908 : Mise en place d'une plateforme de supervision de réseaux IoT.

## Démarrage

```bash
cp .env.example .env   # adapter les mots de passe si besoin
docker compose up -d
```

- Tableau de bord : <http://<IP_VM>:8090>
- Interface web OTBR (Thread) : <http://<IP_VM>:8080>
- Interface web ChirpStack (LoRaWAN) : <http://<IP_VM>:8082>

## Scénarios de robustesse

- **Rejeu d'une trame LoRaWAN** : `docker compose kill -s USR1 lorawan-sim`
- **Arrêt / reprise d'un nœud LoRaWAN** : `docker compose kill -s USR2 lorawan-sim`
- **Redémarrage du broker MQTT** : `docker compose restart mqtt`
- **Redémarrage d'un conteneur réseau** : `docker compose restart zigbee` (ou `otbr`)
