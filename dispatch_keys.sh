ssh-keygen -t ed25519 -f ~/.ssh/cluster_key -N ""

cat << 'EOF' > /tmp/cluster_ssh_config
Host cluster-vm-*.example.internal
    IdentityFile ~/.ssh/id_ed25519
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    LogLevel ERROR
EOF

for h in $(seq 1 10); do
  echo "Deploying keys to $h..."
  scp ~/.ssh/cluster_key cluster_user@cluster-vm-${h}.example.internal:~/.ssh/id_ed25519
  scp ~/.ssh/cluster_key.pub cluster_user@cluster-vm-${h}.example.internal:~/.ssh/id_ed25519.pub
  scp /tmp/cluster_ssh_config cluster_user@cluster-vm-${h}.example.internal:~/.ssh/config
  ssh cluster_user@cluster-vm-${h}.example.internal "cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys && chmod 700 ~/.ssh && chmod 600 ~/.ssh/id_ed25519 ~/.ssh/authorized_keys ~/.ssh/config"
done
