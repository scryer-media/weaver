ARG QBITTORRENT_BASE_IMAGE=qbittorrentofficial/qbittorrent-nox:5.3.0-1
FROM ${QBITTORRENT_BASE_IMAGE}

RUN apk add --no-cache curl

COPY entrypoint.sh /usr/local/bin/qbit-entrypoint.sh

RUN chmod +x /usr/local/bin/qbit-entrypoint.sh

EXPOSE 8080 6881 6881/udp

ENTRYPOINT ["/usr/local/bin/qbit-entrypoint.sh"]
