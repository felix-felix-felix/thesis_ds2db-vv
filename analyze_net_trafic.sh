#!/bin/bash

CAPTURE_DIR=./captures
TMP_FILE=$(mktemp)


# Get IP to container name mapping from docker
declare -A ipmap
while IFS= read -r line; do
  ip=$(echo "$line" | awk '{print $1}')
  name=$(echo "$line" | awk '{print $2}')
  ipmap["$ip"]=$name
done < <(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{$.Name}}{{end}}' $(docker ps -aq))

for pcap in $CAPTURE_DIR/*.pcap; do
  echo "Processing $pcap ..."
  
  tshark -r "$pcap" -q -z conv,tcp > "$TMP_FILE"

  echo ""
  echo "From pcap: $(basename "$pcap")"
  echo "---------------------------------------------"
  awk -v ipmap="$(declare -p ipmap)" '
    BEGIN {
      print "Source        -> Destination   : Bytes"
      print "---------------------------------------------"
      split(ipmap, tmp, "\n")
      eval(tmp[1])
    }
    /^ *[0-9]/ {
      src=$2
      dst=$4
      sent=$7
      rcvd=$8
      gsub(/\./, "", src)
      gsub(/\./, "", dst)

      sub(/\..*/, "", src)
      sub(/\..*/, "", dst)

      src_name=(src in ipmap ? ipmap[src] : src)
      dst_name=(dst in ipmap ? ipmap[dst] : dst)
      printf "%-13s -> %-13s : %s + %s bytes\n", src_name, dst_name, sent, rcvd
    }
  ' "$TMP_FILE"
  echo ""
done

rm "$TMP_FILE"

