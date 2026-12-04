#!/usr/bin/env bash
# Deploy and manage Apache Spark 4.1.3 Standalone Cluster across 10 CS VMs.
# Master runs on VM1 (10.0.0.1:7077); Workers run on VM1..VM10.
#
# Usage (from local machine repo root):
#   ./MP4/bench/setup_spark.sh install   # Download on VM1 & sync to VM2..VM10
#   ./MP4/bench/setup_spark.sh start     # Start Spark Master (VM1) + 10 Workers
#   ./MP4/bench/setup_spark.sh stop      # Stop all Spark processes
#   ./MP4/bench/setup_spark.sh status    # Check running Spark Master/Workers

set -u

USER="${VM_USER:-cluster_user}"
DOMAIN="cluster-vm"
HOSTS=($(seq 1 10))
MASTER_IP="10.0.0.1"
MASTER_URL="spark://${MASTER_IP}:7077"

SPARK_VER="4.1.3"
SPARK_PKG="spark-${SPARK_VER}-bin-hadoop3"
SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VER}/${SPARK_PKG}.tgz"
REMOTE_SPARK_DIR="~/spark"

SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"

host_of() {
    echo "${USER}@${DOMAIN}-${HOSTS[$(($1 - 1))]}.example.internal"
}

install_spark() {
    local vm1
    vm1=$(host_of 1)
    echo "[1/3] Downloading ${SPARK_PKG} on VM1..."
    $SSH "$vm1" "mkdir -p ~/spark_dl && cd ~/spark_dl && \
        if [ ! -f ${SPARK_PKG}.tgz ]; then curl -fSL -o ${SPARK_PKG}.tgz '${SPARK_URL}'; fi && \
        rm -rf ~/spark && mkdir -p ~/spark && \
        tar -xzf ${SPARK_PKG}.tgz -C ~/spark --strip-components=1" || {
        echo "[FAIL] Failed to download/extract Spark on VM1" >&2
        return 1
    }

    echo "[2/3] Configuring spark-env.sh on VM1..."
    $SSH "$vm1" "cat > ~/spark/conf/spark-env.sh <<'EOF'
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3
export SPARK_MASTER_HOST=${MASTER_IP}
export SPARK_WORKER_CORES=2
export SPARK_WORKER_MEMORY=2g
EOF
chmod +x ~/spark/conf/spark-env.sh"

    echo "[3/3] Syncing ~/spark from VM1 to VM2..VM10..."
    for id in $(seq 2 10); do
        (
            local h="${DOMAIN}-${HOSTS[$(($id - 1))]}.example.internal"
            $SSH "$vm1" "rsync -az -e 'ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR' ~/spark/ ${USER}@${h}:~/spark/" \
            && echo "[ok]   sync spark -> VM$id" || echo "[FAIL] sync spark -> VM$id"
        ) &
    done
    wait
}

start_spark() {
    local vm1
    vm1=$(host_of 1)
    echo "Starting Spark Master on VM1 (${MASTER_URL})..."
    $SSH "$vm1" "~/spark/sbin/start-master.sh -h ${MASTER_IP} -p 7077"
    sleep 2

    echo "Starting Spark Workers on VM1..VM10..."
    for id in $(seq 1 10); do
        (
            local target
            target=$(host_of "$id")
            $SSH "$target" "~/spark/sbin/start-worker.sh ${MASTER_URL}" >/dev/null \
            && echo "[ok]   worker VM$id" || echo "[FAIL] worker VM$id"
        ) &
    done
    wait
    echo "Spark cluster started. Master Web UI: http://${MASTER_IP}:8080"
}

stop_spark() {
    for id in $(seq 1 10); do
        (
            local target
            target=$(host_of "$id")
            $SSH "$target" "~/spark/sbin/stop-worker.sh >/dev/null 2>&1; ~/spark/sbin/stop-master.sh >/dev/null 2>&1; true" \
            && echo "[ok]   stop spark VM$id"
        ) &
    done
    wait
}

status_spark() {
    for id in $(seq 1 10); do
        local target
        target=$(host_of "$id")
        echo -n "VM$id: "
        $SSH "$target" "pgrep -af 'org.apache.spark.deploy' | awk '{print \$NF}' | tr '\n' ' '; echo ''"
    done
}

gen_data() {
    local size_mb="${1:-100}"
    echo "Generating two ${size_mb} MiB deterministic datasets on VM1..VM10 in parallel..."
    for id in $(seq 1 10); do
        (
            local target
            target=$(host_of "$id")
            $SSH "$target" "cd ~/Distributed-Systems && python3 MP4/bench/generate_datasets.py --size-mb ${size_mb} --seed 42" \
            && echo "[ok]   gen_data VM$id" || echo "[FAIL] gen_data VM$id"
        ) &
    done
    wait
}

case "${1:-}" in
    install)  install_spark ;;
    start)    start_spark ;;
    stop)     stop_spark ;;
    status)   status_spark ;;
    gen_data) gen_data "${2:-100}" ;;
    *)
        echo "Usage: $0 {install|start|stop|status|gen_data [size_mb]}" >&2
        exit 1
        ;;
esac
