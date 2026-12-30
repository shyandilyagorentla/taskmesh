FROM golang@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder
ENV GOTOOLCHAIN=local
ENV CGO_ENABLED=0
RUN go version
RUN go install -trimpath github.com/tianon/gosu@29b939aa5bd4dc588af765b8248f6e39150d2565
RUN go version -m /go/bin/gosu
FROM library/postgres@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93
USER 0
RUN apk upgrade --no-cache
COPY --from=builder --chmod=0755 --chown=0:0 /go/bin/gosu /usr/local/bin/gosu
RUN gosu --version && gosu postgres true
