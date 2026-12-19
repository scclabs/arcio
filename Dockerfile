FROM alpine:3.20.3

ARG VERSION=0.2.0
ARG REVISION=unknown

LABEL org.opencontainers.image.source="https://github.com/scclabs/arcio"
LABEL org.opencontainers.image.description="ArcIO Kubernetes-native hybrid-flash CSI filesystem"
LABEL org.opencontainers.image.version="${VERSION}"
LABEL org.opencontainers.image.revision="${REVISION}"

RUN apk add --no-cache \
    ca-certificates \
    fuse3 \
    attr \
    util-linux \
    curl \
    bash \
    coreutils \
    && addgroup -g 1000 -S arcio \
    && adduser -u 1000 -S -G arcio -H -s /sbin/nologin arcio \
    && echo "user_allow_other" >> /etc/fuse.conf

COPY dist/arcd /usr/local/bin/arcd
COPY dist/arcctl /usr/local/bin/arcctl

RUN chmod 0755 /usr/local/bin/arcd /usr/local/bin/arcctl

ENTRYPOINT ["/usr/local/bin/arcd"]
