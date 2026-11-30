#!/usr/bin/env bash
# Launch the integrations artifact on an 8 vCPU / 16 GiB host with JDK 21.
# Usage: SECKILL_GC=zgc|g1 ./start-8c16g.sh /path/to/seckill-bootstrap.jar [Spring options...]
set -euo pipefail

jar_path=${1:?Pass the executable bootstrap JAR as the first argument}
shift
log_dir=${SECKILL_GC_LOG_DIR:-/var/log/seckill}
mkdir -p "$log_dir"
java_cmd=${JAVA_HOME:+$JAVA_HOME/bin/}java
case "${SECKILL_GC:-zgc}" in
  zgc)
    collector=(-XX:+UseZGC -XX:+ZGenerational -XX:SoftMaxHeapSize=8g -XX:ConcGCThreads=2 -XX:ParallelGCThreads=4)
    ;;
  g1)
    collector=(-XX:+UseG1GC -XX:+UnlockExperimentalVMOptions -XX:MaxGCPauseMillis=30
               -XX:G1NewSizePercent=40 -XX:G1MaxNewSizePercent=60 -XX:InitiatingHeapOccupancyPercent=45
               -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=8m)
    ;;
  *) echo "SECKILL_GC must be zgc or g1" >&2; exit 2 ;;
esac
exec "$java_cmd" -Xms10g -Xmx10g -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=512m \
    -XX:MaxDirectMemorySize=1536m -XX:ReservedCodeCacheSize=256m -XX:+AlwaysPreTouch \
    -XX:+UseStringDeduplication -Djdk.tracePinnedThreads=short \
    -XX:+HeapDumpOnOutOfMemoryError "-XX:HeapDumpPath=$log_dir/heapdump.hprof" \
    "-Xlog:gc*,gc+stats=info:file=$log_dir/gc.log:time,uptime,level,tags:filecount=10,filesize=50m" \
    "${collector[@]}" -Dspring.profiles.active=integrations -jar "$jar_path" "$@"
