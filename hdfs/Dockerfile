# HDFS image used for the namenode, the datanodes and the one-shot hdfs-init job.
# Modification of the official image: a data directory owned by the hadoop user,
# so that Docker volumes mounted there are writable and survive restarts.
FROM apache/hadoop:3.4.1
RUN sudo mkdir -p /hadoop-data && sudo chown hadoop:users /hadoop-data
VOLUME ["/hadoop-data"]
