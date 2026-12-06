#!/bin/sh
set -e
PW=/mosquitto/data/passwd
ACL=/mosquitto/data/acl

rm -f "$PW"
mosquitto_passwd -c -b "$PW" "$MQTT_ADMIN_USER" "$MQTT_ADMIN_PASS"
mosquitto_passwd -b "$PW" "$MQTT_ZIGBEE_USER" "$MQTT_ZIGBEE_PASS"
mosquitto_passwd -b "$PW" "$MQTT_CHIRPSTACK_USER" "$MQTT_CHIRPSTACK_PASS"
mosquitto_passwd -b "$PW" "$MQTT_LORAWAN_USER" "$MQTT_LORAWAN_PASS"
mosquitto_passwd -b "$PW" "$MQTT_THREAD_USER" "$MQTT_THREAD_PASS"
mosquitto_passwd -b "$PW" "$MQTT_DASHBOARD_USER" "$MQTT_DASHBOARD_PASS"

cp /mosquitto/config/acl "$ACL"

chown mosquitto:mosquitto "$PW" "$ACL"
chmod 0700 "$PW" "$ACL"

exec mosquitto -c /mosquitto/config/mosquitto.conf