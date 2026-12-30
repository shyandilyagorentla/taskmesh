ARG BASE_IMAGE
FROM ${BASE_IMAGE}

USER root

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --chown=10001:10001 app.jar /app/app.jar

USER 10001:10001

ENV HOME=/tmp

ENTRYPOINT ["java", "-Djava.io.tmpdir=/tmp", "-Duser.home=/tmp", "-jar", "/app/app.jar"]
