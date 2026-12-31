FROM apache/kafka@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7
USER 0
RUN apk upgrade --no-cache
USER appuser

USER root
RUN apk add --no-cache 'sqlite-libs>=3.54.1-r2'
USER appuser
