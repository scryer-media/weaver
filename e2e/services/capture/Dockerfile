# Packet capture and link control inside Weaver's network namespace, for the
# advanced-networking flows. Runs with network_mode service:weaver, so every
# interface it sees is one of Weaver's.
FROM alpine:latest@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc
RUN apk add --no-cache tcpdump iproute2 python3
COPY capture.py /capture.py
EXPOSE 8099
ENTRYPOINT ["python3", "-u", "/capture.py"]
