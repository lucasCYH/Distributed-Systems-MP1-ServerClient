
for h in $(seq 1 10); do   
echo "Force stopping $h...";
ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR \
cluster-vm-${h}.example.internal "pkill -9 -u \$USER -x server; pkill -9 -u \$USER -f 'bins/server'; 
fuser -k 9080/tcp 2>/dev/null || true"; done