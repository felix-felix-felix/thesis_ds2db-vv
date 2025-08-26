FROM nicolaka/netshoot:latest

# install tcdump and py 
RUN apk add --no-cache tcpdump bash coreutils gawk  python3 py3-pip docker-cli libpcap openssl
# create venv and install flask 
RUN python3 -m venv /venv && \
    /venv/bin/pip install --no-cache-dir flask && \
    /venv/bin/pip install --no-cache-dir docker
# copy actual script 
COPY analyze_net_traffic.sh /app/analyze_net_traffic.sh
RUN chmod +x /app/analyze_net_traffic.sh
# copy flask wrapper 
COPY analyze_net_traffic.py /app/analyze_net_traffic.py
RUN chmod +x /app/analyze_net_traffic.py

WORKDIR /app
ENV PATH="/venv/bin:$PATH"
# run wrapper 
ENTRYPOINT ["python3", "/app/analyze_net_traffic.py"]

#ENTRYPOINT ["/app/analyze_net_traffic.sh"]
