for h in $(seq 1 10); do
  rsync -az --exclude bins --exclude .git ./ cs425-$h:Distributed-Systems/ &
done
wait