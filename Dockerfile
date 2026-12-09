FROM python:3.12-slim-trixie
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 \
    NASB_ZFS_BINARY=/usr/sbin/zfs
# Debian ships the OpenZFS userland in contrib. The host supplies the kernel module.
RUN sed -i 's/^Components: main$/Components: main contrib/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini zfsutils-linux \
    && test -x "$NASB_ZFS_BINARY" \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY app ./app
COPY config/config.example.toml /config/config.toml
RUN pip install . && mkdir -p /config/data /restore

EXPOSE 8787
ENTRYPOINT ["/usr/bin/tini", "-g", "--"]
CMD ["nasbackup", "--config", "/config/config.toml", "serve", "--host", "0.0.0.0", "--port", "8787"]
