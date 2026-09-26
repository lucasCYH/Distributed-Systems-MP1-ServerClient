#!/bin/bash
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
  send $1 join
  echo $(grep "^127.0.0.1" out$1.txt | cut -d' ' -f2 | sort)
}

# list_self()

# display_suspects()

# switch ({suspect, nosuspect})

# display

# protocol

# () {
#   > out$1.txt
#   send $1 join
#   echo $(grep "^127.0.0.1" out$1.txt | cut -d' ' -f2 | sort)
# }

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

sleep 2
check 1 "9081 9082"

start_node 5
sleep 2

check 2 "9081 9082 9085"

check 5 "9081 9082 9085"

leave 2
sleep 5

check 5 "9081 9085"

join 2

check 1 "9081 9082 9085"

# sleep 3
# check 1 "9081 9082"

# check 3 "9081 9082 9083"

# echo "== 加入 4 5"
# start_node 4
# start_node 5
# sleep 3
# check 1 "9081 9082 9083 9084 9085"
# check 2 "9081 9082 9083 9084 9085"
# check 3 "9081 9082 9083 9084 9085"
# check 4 "9081 9082 9083 9084 9085"
# check 5 "9081 9082 9083 9084 9085"

# echo "== 4 5 離開"
# send 4 leave
# send 5 leave
# sleep 10 # Alive -> Suspicious (2s) -> Dead (2s) -> 移除 (4s)
# check 1 "9081 9082 9083"
# check 2 "9081 9082 9083"
# check 3 "9081 9082 9083"

# echo "== node 1 最後的 list_mem"
# > out1.txt
# send 1 list_mem
# sleep 1
# grep "^127.0.0.1" out1.txt

stop_all
