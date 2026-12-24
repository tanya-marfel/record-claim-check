ARG PROXY_IMAGE=quay.io/kroxylicious/proxy:0.25.0@sha256:af17746947becba3faaef8b34f9bb1f0e1d615e0b467da4191519f0f860805f8

FROM ${PROXY_IMAGE}

COPY --chown=185:0 claim-check/ /opt/kroxylicious/classpath-plugins/claim-check/
