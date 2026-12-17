# [TV1] Hadoop 3.4.1 + mã MapReduce để chạy Hadoop Streaming (mapper/reducer viết bằng Python).
# Dựng trên shoppulse/hadoop (infra/docker/hadoop, đã có python3, chạy được cả amd64 và arm64),
# nên phải build image đó trước: `make images` đã sắp đúng thứ tự.
FROM shoppulse/hadoop:3.4.1
COPY --chown=hadoop:hadoop mapreduce/ /opt/shoppulse/mapreduce/
