#!/bin/bash
make -C MP2
BIN=$(pwd)/MP2/bins/mp2
WORK=$(mktemp -d)
cd $WORK

echo "1 127.0.0.1 9081" >  machines.txt
echo "2 127.0.0.1 9082" >> machines.txt
echo "3 127.0.0.1 9083" >> machines.txt
echo "4 127.0.0.1 9084" >> machines.txt
echo "5 127.0.0.1 9085" >> machines.txt

start_node() {
  touch cmd$1.txt
  tail -f cmd$1.txt | $BIN -i $1 -c machines.txt >> out$1.txt &
  sleep 1
}

stop_node() {
  pkill -f "tail -f cmd$1.txt"
}

stop_all() {
  pkill -f "tail -f cmd"
  sleep 1
  pkill -f "$BIN"
  rm -rf $WORK
}

send() {
  echo "$2" >> cmd$1.txt
  sleep 1
}

list_mem() {
  > out$1.txt
  send $1 list_mem
  echo $(grep "^127.0.0.1" out$1.txt | cut -d' ' -f2 | sort)
}

join() {
  > out$1.txt
  send $1 join
  echo $(grep "^127.0.0.1" out$1.txt | cut -d' ' -f2 | sort)
}

leave() {
  > out$1.txt
  send $1 leave
  echo $(grep "^127.0.0.1" out$1.txt | cut -d' ' -f2 | sort)
}

list_self() {
  > out$1.txt
  send $1 list_self
  grep "^127.0.0.1" out$1.txt | tail -n 1
}

# list_self 應回傳自己的 port，且 heartbeat 會持續遞增
check_list_self() {
  want=$((9080 + $1))
  first=$(list_self $1)
  second=$(list_self $1)
  port=$(echo "$first" | cut -d' ' -f2)
  hb1=$(echo "$first" | cut -d' ' -f3)
  hb2=$(echo "$second" | cut -d' ' -f3)
  if [ "$port" != "$want" ]; then
    echo "FAIL list_self node $1: got port [$port], want [$want]"
  elif [ -z "$hb1" ] || [ -z "$hb2" ] || [ "$hb2" -le "$hb1" ]; then
    echo "FAIL list_self node $1: heartbeat not increasing [$hb1] -> [$hb2]"
  else
    echo "PASS list_self node $1: port $port, heartbeat $hb1 -> $hb2"
  fi
}

check() {
  got=$(list_mem $1)
  if [ "$got" = "$2" ]; then
    echo "PASS node $1: $got"
  else
    echo "FAIL node $1: got [$got], want [$2]"
  fi
}

echo "== 啟動 1 2 3"

start_node 1
start_node 2
check 1 "9081 9082"
start_node 5
check 2 "9081 9082 9085"
check 5 "9081 9082 9085"
leave 2
check 5 "9081 9085"
join 2
check 1 "9081 9082 9085"
check_list_self 1
check_list_self 5

stop_all



