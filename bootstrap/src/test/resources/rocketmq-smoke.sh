#!/usr/bin/env bash
# Single-host broker and standalone gRPC proxy for the integrations startup smoke.
set -euo pipefail
cd "$ROCKETMQ_HOME/bin"
export NAMESRV_ADDR=127.0.0.1:9876
export JAVA_OPT_EXT="-XX:ActiveProcessorCount=2 -Xms128m -Xmx256m -Xmn48m -XX:MaxDirectMemorySize=160m"
# The upstream admin script unconditionally allocates 1 GiB per command.
sed -i 's/-Xms1g -Xmx1g -Xmn256m/-XX:ActiveProcessorCount=2 -Xms32m -Xmx96m -Xmn16m/g' tools.sh
diagnose_exit() {
    if (( $? != 0 )); then
        for file in /tmp/smoke-*.log "$HOME"/logs/rocketmqlogs/{namesrv,broker,proxy}.log; do
            if [[ -f "$file" ]]; then
                echo "Last records from $file" >&2
                tail -n 30 "$file" >&2
            fi
        done
    fi
}
trap diagnose_exit EXIT

wait_for_listener() {
    local name=$1 port=$2 pid=$3 deadline=$((SECONDS + 60))
    until (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; do
        if ! kill -0 "$pid" 2>/dev/null || (( SECONDS >= deadline )); then
            echo "$name failed to open port $port" >&2
            return 1
        fi
        sleep 1
    done
}
# A standalone proxy preserves the host/port from the client in broker discovery responses.
cat > /tmp/smoke-proxy.json <<PROXY
{"rocketMQClusterName":"DefaultCluster","useEndpointPortFromRequest":true,"grpcClientConsumerLongPollingTimeoutMillis":3000}
PROXY
sh mqnamesrv >/tmp/smoke-namesrv.log 2>&1 &
namesrv_pid=$!
wait_for_listener namesrv 9876 "$namesrv_pid"
cat > /tmp/smoke-broker.conf <<'CONF'
brokerClusterName=DefaultCluster
brokerName=smoke-broker
brokerId=0
brokerIP1=127.0.0.1
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true
mappedFileSizeCommitLog=16777216
CONF
sh mqbroker -n "$NAMESRV_ADDR" -c /tmp/smoke-broker.conf >/tmp/smoke-broker.log 2>&1 &
broker_pid=$!
wait_for_listener broker 10911 "$broker_pid"
deadline=$((SECONDS + 60))
until sh mqadmin clusterList -n "$NAMESRV_ADDR" >/tmp/smoke-cluster.log 2>&1 &&
        grep -q smoke-broker /tmp/smoke-cluster.log; do
    if ! kill -0 "$namesrv_pid" || ! kill -0 "$broker_pid" || (( SECONDS >= deadline )); then
        echo "The smoke broker did not register with the nameserver" >&2
        exit 1
    fi
    sleep 1
done
for topic in order-create payment-create channel-deduct redis-sync audit-event; do
    case "$topic" in
        order-create|audit-event) message_type=NORMAL ;;
        *) message_type=DELAY ;;
    esac
    sh mqadmin updateTopic -b 127.0.0.1:10911 -t "seckill-$topic" -r 2 -w 2 -a "+message.type=$message_type"
done
sh mqproxy -n "$NAMESRV_ADDR" -pc /tmp/smoke-proxy.json -pm cluster >/tmp/smoke-proxy.log 2>&1 &
proxy_pid=$!
wait_for_listener proxy 8081 "$proxy_pid"
echo 'Seckill smoke topics and gRPC proxy ready'
while kill -0 "$namesrv_pid" && kill -0 "$broker_pid" && kill -0 "$proxy_pid"; do
    sleep 1
done
echo "A RocketMQ fixture process exited" >&2
exit 1
