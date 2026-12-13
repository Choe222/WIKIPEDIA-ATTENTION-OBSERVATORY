data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

data "aws_security_group" "vpc_default" {
  name   = "default"
  vpc_id = data.aws_vpc.default.id
}

data "aws_security_group" "ssh" {
  name   = var.ssh_security_group_name
  vpc_id = data.aws_vpc.default.id
}

data "aws_ami" "ubuntu_2404" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

data "aws_iam_instance_profile" "compute" {
  name = var.iam_instance_profile_name
}

resource "aws_instance" "k3s_server" {
  ami                                  = data.aws_ami.ubuntu_2404.id
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnets.default.ids[0]
  vpc_security_group_ids               = [data.aws_security_group.vpc_default.id, data.aws_security_group.ssh.id]
  iam_instance_profile                 = data.aws_iam_instance_profile.compute.name
  associate_public_ip_address          = true
  instance_initiated_shutdown_behavior = "terminate"

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_size_gb
    encrypted             = true
    delete_on_termination = true
  }

  volume_tags = {
    Project   = "wiki-obs"
    ManagedBy = "terraform"
    Cluster   = "wiki-obs-k3s"
    Role      = "server"
  }

  user_data = <<-EOF
    #!/usr/bin/env bash
    set -euxo pipefail

    shutdown -h +${var.auto_shutdown_minutes} "Auto-terminate k3s server watchdog triggered"

    fallocate -l 4G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=4096
    chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
    echo '/swapfile none swap sw 0 0' >> /etc/fstab

    if [[ -n '${var.ssh_public_key}' ]]; then
      mkdir -p /home/ubuntu/.ssh
      echo '${var.ssh_public_key}' >> /home/ubuntu/.ssh/authorized_keys
      chmod 700 /home/ubuntu/.ssh && chmod 600 /home/ubuntu/.ssh/authorized_keys
      chown -R ubuntu:ubuntu /home/ubuntu/.ssh
    fi

    apt-get update -y
    apt-get install -y ca-certificates curl gnupg git make tmux jq unzip
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
    chmod a+r /etc/apt/keyrings/docker.gpg
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu noble stable" \
      > /etc/apt/sources.list.d/docker.list
    apt-get update -y
    apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
    usermod -aG docker ubuntu

    PRIVATE_IP=$(hostname -I | awk '{print $1}')
    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="${var.k3s_version}" K3S_TOKEN="${var.k3s_token}" sh -s - server \
      --node-ip="$PRIVATE_IP" \
      --node-label="wiki-obs/role=server" \
      --disable=traefik \
      --write-kubeconfig-mode=600
    mkdir -p /home/ubuntu/.kube
    cp /etc/rancher/k3s/k3s.yaml /home/ubuntu/.kube/config
    chmod 600 /home/ubuntu/.kube/config
    chown -R ubuntu:ubuntu /home/ubuntu/.kube
  EOF

  tags = {
    Name    = "wiki-obs-k3s-server"
    Project = "wiki-obs"
    Role    = "server"
  }
}

resource "aws_instance" "k3s_agent" {
  count                                = var.worker_count
  ami                                  = data.aws_ami.ubuntu_2404.id
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnets.default.ids[0]
  vpc_security_group_ids               = [data.aws_security_group.vpc_default.id]
  iam_instance_profile                 = data.aws_iam_instance_profile.compute.name
  associate_public_ip_address          = true
  instance_initiated_shutdown_behavior = "terminate"
  depends_on                           = [aws_instance.k3s_server]

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_size_gb
    encrypted             = true
    delete_on_termination = true
  }

  volume_tags = {
    Project   = "wiki-obs"
    ManagedBy = "terraform"
    Cluster   = "wiki-obs-k3s"
    Role      = "worker"
  }

  user_data = <<-EOF
    #!/usr/bin/env bash
    set -euxo pipefail

    shutdown -h +${var.auto_shutdown_minutes} "Auto-terminate k3s agent watchdog triggered"

    fallocate -l 4G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=4096
    chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
    echo '/swapfile none swap sw 0 0' >> /etc/fstab

    if [[ -n '${var.ssh_public_key}' ]]; then
      mkdir -p /home/ubuntu/.ssh
      echo '${var.ssh_public_key}' >> /home/ubuntu/.ssh/authorized_keys
      chmod 700 /home/ubuntu/.ssh && chmod 600 /home/ubuntu/.ssh/authorized_keys
      chown -R ubuntu:ubuntu /home/ubuntu/.ssh
    fi

    apt-get update -y
    apt-get install -y ca-certificates curl unzip

    PRIVATE_IP=$(hostname -I | awk '{print $1}')
    SERVER_IP="${aws_instance.k3s_server.private_ip}"
    for _ in $(seq 1 60); do
      if curl -kfsS "https://$SERVER_IP:6443/cacerts" >/dev/null 2>&1; then
        break
      fi
      sleep 5
    done

    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="${var.k3s_version}" \
      K3S_URL="https://$SERVER_IP:6443" \
      K3S_TOKEN="${var.k3s_token}" \
      sh -s - agent --node-ip="$PRIVATE_IP" --node-label="wiki-obs/role=worker"
  EOF

  tags = {
    Name    = "wiki-obs-k3s-agent-${count.index + 1}"
    Project = "wiki-obs"
    Role    = "worker"
  }
}
