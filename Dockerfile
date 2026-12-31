# Copyright The DelayMesh Authors
# SPDX-License-Identifier: Apache-2.0

# Contains the same files as the package for hosts. Use build/image.sh to build it. It only copies
# files, so the image for another architecture needs no emulation.
FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b

ARG VERSION
ARG REVISION
ARG CREATED

# Without these, the image would have the values of its base image.
LABEL org.opencontainers.image.title="DelayMesh" \
      org.opencontainers.image.description="A distributed delayed delivery service" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$REVISION" \
      org.opencontainers.image.created="$CREATED" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.source="https://github.com/likun758/delay-mesh"

COPY target/image/ /opt/delaymesh/

USER 10001:10001
EXPOSE 8080 8081 9080
ENTRYPOINT ["/opt/delaymesh/bin/delaymesh", "run"]
