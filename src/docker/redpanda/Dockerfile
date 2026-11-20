FROM redpandadata/redpanda:latest

COPY ./redpanda.yaml /etc/redpanda/redpanda.yaml
COPY ./entrypoint.sh /usr/local/bin/custom-entrypoint.sh

USER root
RUN chmod +x /usr/local/bin/custom-entrypoint.sh && \
    chown -R redpanda:redpanda /etc/redpanda
USER redpanda

EXPOSE 9092

ENTRYPOINT ["/usr/local/bin/custom-entrypoint.sh"]
CMD ["redpanda", "start", "--overprovisioned", "--smp", "1", "--memory", "1G", "--reserve-memory", "0M", "--check=false"]