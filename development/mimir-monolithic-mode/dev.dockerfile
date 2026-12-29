FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e

RUN     mkdir /mimir
WORKDIR /mimir
COPY     ./mimir ./
