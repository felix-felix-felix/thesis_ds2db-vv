#!/usr/bin/env bash


containers=("$@")

if [ ${#containers[@]} -eq 0 ]; then
  containers=("client" "kafka" "postgres" "trino")
fi

declare -A ips
for c in "${containers[@]}"; do
    ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$c")
    ips[$c]=$ip
done

bridge=$(docker network inspect ds2db-network \
  --format '{{.Id}}' | cut -c1-12)
bridge_iface="br-$bridge"

echo "Monitoring traffic between: ${containers[*]}"
for c in "${containers[@]}"; do
    echo "  $c -> ${ips[$c]}"
done
echo "Bridge: $bridge_iface"
echo

sudo tcpdump -i "$bridge_iface" -n -tt -l \
    "host ${ips[coordinator]} or host ${ips[kafka]} or host ${ips[postgres]} or host ${ips[trino]}" \
    | awk '
    {
        timestamp = $1
        if ($3 ~ /^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$/) {
            src = $3
            dst = $5
            sub(/\.[0-9]+$/, "", src)
            sub(/:$/, "", dst)
            sub(/\.[0-9]+$/, "", dst)
            len = $NF
            if (len ~ /^[0-9]+$/) {
                print timestamp, src, dst, len
            }
        }
    }
    '
