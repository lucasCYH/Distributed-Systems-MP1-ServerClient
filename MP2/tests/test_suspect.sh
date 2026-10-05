#!/bin/bash
# switch {suspect, nosuspect} + display_suspects + display_protocol
if [ -d "MP2" ]; then
  make -C MP2
  BIN="$(pwd)/MP2/bins/mp2"
else
  make
  BIN="$(pwd)/bins/mp2"
fi
WORK=$(mktemp -d)
cd "$WORK"

echo "1 127.0.0.1 9081" >  machines.txt
echo "2 127.0.0.1 9082" >> machines.txt
echo "3 127.0.0.1 9083" >> machines.txt
echo "4 127.0.0.1 9084" >> machines.txt

start_node() {
  touch cmd$1.txt
  tail -f cmd$1.txt | "$BIN" -i $1 -c machines.txt >> out$1.txt &
  sleep 0.5
}

crash_node() {
  pkill -f "tail -f cmd$1.txt"
}

stop_all() {
  pkill -f "tail -f cmd"
  sleep 1
  pkill -f "$BIN"
  rm -rf "$WORK"
}

send() {
  echo "$2" >> cmd$1.txt
  sleep 1
}

run() {
  local before=$(wc -c < out$1.txt)
  send $1 "$2"
  tail -c +$((before + 1)) out$1.txt
}

ports() {
  grep "^127.0.0.1" | cut -d' ' -f2 | sort -u | xargs
}

expect() {
  if [ "$2" = "$3" ]; then
    echo "PASS $1: $2"
  else
    echo "FAIL $1: got [$2], want [$3]"
  fi
}

protocol() {
  run $1 display_protocol | grep "^GOSSIP" | tail -n 1
}

# Suspicious 只維持 timeouts.Suspicious (500ms)，所以每 100ms 輪詢 display_suspects，
# 最多 3 秒，回傳看過的 suspect port。
poll_suspects() {
  local before=$(wc -c < out$1.txt)
  for _ in $(seq 30); do
    echo display_suspects >> cmd$1.txt
    sleep 0.1
  done
  sleep 0.3
  tail -c +$((before + 1)) out$1.txt | ports
}

echo "== 啟動 1 2 3 4"
start_node 1
start_node 2
start_node 3
start_node 4

expect "protocol node 1" "$(protocol 1)" "GOSSIP"

send 2 "switch suspect"

sleep 1
for n in 1 2 3 4; do
  expect "protocol node $n" "$(protocol $n)" "GOSSIP_S"
done

expect "display_suspects node 1 (idle)" "$(run 1 display_suspects | ports)" ""

crash_node 3
expect "display_suspects node 1" "$(poll_suspects 1)" "9083"
sleep 2
expect "node 3 removed" "$(run 1 list_mem | ports)" "9081 9082 9084"

send 4 "switch nosuspect"
sleep 1
for n in 1 2 4; do
  expect "protocol node $n" "$(protocol $n)" "GOSSIP"
done

crash_node 4
expect "display_suspects node 1 (nosuspect)" "$(poll_suspects 1)" "9083"
sleep 2
expect "node 4 removed" "$(run 1 list_mem | ports)" "9081 9082"

stop_all
