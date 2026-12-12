# syntax=docker/dockerfile:1.7
FROM python:3.12-slim-trixie AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build
COPY pyproject.toml README.md ./
COPY app ./app
# Build the application and all wheels once; the runtime image never needs a
# compiler or pip's download cache.
RUN pip wheel --no-cache-dir --wheel-dir /wheels .

FROM python:3.12-slim-trixie AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    NASB_ZFS_BINARY=/usr/sbin/zfs

# Debian ships the OpenZFS userland in contrib. The host supplies the kernel
# module and /dev/zfs. Keep only the runtime packages.
RUN sed -i 's/^Components: main$/Components: main contrib/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini zfsutils-linux \
    && test -x "$NASB_ZFS_BINARY" \
    && rm -rf /var/lib/apt/lists/* /var/cache/apt/* /usr/share/doc/* /usr/share/man/* /usr/share/locale/*

COPY --from=builder /wheels /wheels
RUN pip install --no-cache-dir --no-compile --no-index --find-links=/wheels nasbackup \
    && rm -rf /wheels /root/.cache /usr/local/lib/python3.12/ensurepip \
    && rm -rf /usr/local/lib/python3.12/site-packages/pip* \
              /usr/local/lib/python3.12/site-packages/setuptools* \
              /usr/local/lib/python3.12/site-packages/wheel* \
    && find /usr/local/lib/python3.12 -type d -name __pycache__ -prune -exec rm -rf {} +

COPY config/config.example.toml /config/config.toml
RUN mkdir -p /config/data /restore

WORKDIR /app
EXPOSE 8787
ENTRYPOINT ["/usr/bin/tini", "-g", "--"]
CMD ["nasbackup", "--config", "/config/config.toml", "serve", "--host", "0.0.0.0", "--port", "8787"]
