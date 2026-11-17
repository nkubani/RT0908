#!/bin/sh
set -e
PW=/mosquitto/data/passwd
ACL=/mosquitto/data/acl

mosquitto_passwd -c -b "$PW" "$MQTT_ADMIN_USER" "$MQTT_ADMIN_PASS"
mosquitto_passwd -b "$PW" "$MQTT_ZIGBEE_USER" "$MQTT_ZIGBEE_PASS"

cp /mosquitto/config/acl "$ACL"

chown mosquitto:mosquitto "$PW" "$ACL"
chmod 0700 "$PW" "$ACL"

exec mosquitto -c /mosquitto/config/mosquitto.conf