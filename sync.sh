for h in $(seq 1 10); do
  rsync -az --exclude bins --exclude .git ./ cluster-vm-$h.example.internal:Distributed-Systems/ &
done
wait
