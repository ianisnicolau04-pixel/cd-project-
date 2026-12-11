FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends iproute2 tcpdump && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir paho-mqtt==2.1.0

WORKDIR /app
COPY publishers.py start_devices.sh ./

ENTRYPOINT ["sh", "start_devices.sh"]
