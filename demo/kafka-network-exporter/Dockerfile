FROM python:3.12-alpine

ARG CKC_SYSTEM_PACKAGES=nftables
RUN apk add --no-cache ${CKC_SYSTEM_PACKAGES}
COPY exporter.py /app/exporter.py
EXPOSE 9406
ENTRYPOINT ["python3", "/app/exporter.py"]
