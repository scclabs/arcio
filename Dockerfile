FROM alpine:3.20

LABEL org.opencontainers.image.source="https://github.com/scclabs/arcio"
LABEL org.opencontainers.image.description="ArcIO Kubernetes-native hybrid-flash CSI filesystem"

RUN apk add --no-cache \
    ca-certificates \
    fuse3 \
    attr \
    util-linux \
    curl \
    bash \
    coreutils \
    && echo "user_allow_other" >> /etc/fuse.conf

COPY dist/arcd /usr/local/bin/arcd
COPY dist/arcctl /usr/local/bin/arcctl

RUN chmod +x /usr/local/bin/arcd /usr/local/bin/arcctl

ENTRYPOINT ["/usr/local/bin/arcd"]
