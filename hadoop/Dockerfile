# HDFS image: one NameNode and one DataNode share this image.
# Based on the course reference cluster (tmiroslav97/asvsp-architecture), without YARN.
FROM apache/hadoop:3.5.0

USER root
# Pre-create the data directories so new named volumes get the right owner.
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data \
    && chown -R hadoop:hadoop /hadoop
COPY --chown=hadoop:users config/ /opt/hadoop/etc/hadoop/

USER hadoop
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "/opt/starter.sh"]
