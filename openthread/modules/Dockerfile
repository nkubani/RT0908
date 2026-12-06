# Conteneur d'initialisation pour charger les modules iptables du noyau de l'hote
# necessaires au pare-feu et au NAT64 de l'OTBR.

FROM alpine:3.20
RUN apk add --no-cache kmod

# Charge les modules iptables et ip_set
# Docker Desktop n'a pas /lib/modules, on considère qu'ils sont déjà intégrés au noyau
CMD ["sh", "-c", "modprobe -a ip_tables iptable_filter iptable_nat iptable_mangle ip6_tables ip6table_filter ip6table_nat ip6table_mangle ip_set || echo 'modules iptables non charges (deja integres au noyau ?)'; touch /tmp/ready; exec tail -f /dev/null"]
