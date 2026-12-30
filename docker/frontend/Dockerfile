ARG BASE_IMAGE
FROM ${BASE_IMAGE}

USER root

RUN apk upgrade --no-cache

COPY --chmod=0644 nginx.conf /etc/nginx/taskmesh.conf
COPY dist/ /srv/taskmesh/

RUN find /srv/taskmesh -type d -exec chmod 0755 '{}' +
RUN find /srv/taskmesh -type f -exec chmod 0644 '{}' +

USER 10001:10001

EXPOSE 8080

ENTRYPOINT ["nginx", "-c", "/etc/nginx/taskmesh.conf", "-g", "daemon off;"]
