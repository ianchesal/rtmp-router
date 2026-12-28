data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
}

# Not ephemeral: Tailscale deletes ephemeral devices which go offline, and this
# one has to survive a reboot. up and down remove old devices instead.
resource "tailscale_tailnet_key" "join" {
  description   = "rtmp-router server"
  reusable      = false
  ephemeral     = false
  preauthorized = true
  expiry        = 3600
  tags          = ["tag:rtmp-router"]
}

locals {
  # Created by hand, see README.md. It can only run the emergency console.
  instance_profile = var.emergency_console ? "rtmp-router-console" : null

  nftables = templatefile("${path.module}/server/nftables.conf.tftpl", { home_ip = var.home_ip })

  server_files = merge(
    { for name in ["setup", "ready-check", "idle-shutdown", "install-files"] :
      "/opt/rtmp-router/bin/${name}" => { mode = "0755", content = file("${path.module}/server/${name}") }
    },
    { for name in ["rtmp-router-ready.service", "rtmp-router-idle.service", "rtmp-router-idle.timer"] :
      "/etc/systemd/system/${name}" => { mode = "0644", content = file("${path.module}/server/${name}") }
    },
    {
      "/opt/rtmp-router/compose.yaml" = { mode = "0644", content = file("${path.module}/compose.yaml") }
      "/etc/nftables.conf"            = { mode = "0644", content = local.nftables }
      "/etc/rtmp-router.env"          = { mode = "0644", content = "SHUTDOWN_AFTER_HOURS=${var.shutdown_after_hours}\n" }
      "/root/tailscale-key"           = { mode = "0600", content = tailscale_tailnet_key.join.key }
    },
  )

  user_data = templatefile("${path.module}/cloud-init.yaml.tftpl", { files = local.server_files })
}

# No SSH key pair: logins are by Tailscale SSH, or the emergency console.
resource "aws_instance" "router" {
  ami                                  = data.aws_ami.ubuntu.id
  instance_type                        = "t3.small"
  subnet_id                            = aws_subnet.public.id
  vpc_security_group_ids               = [aws_security_group.router.id]
  associate_public_ip_address          = true
  iam_instance_profile                 = local.instance_profile
  instance_initiated_shutdown_behavior = "terminate"
  user_data_base64                     = base64gzip(local.user_data)
  tags                                 = { Name = "rtmp-router" }

  # One hop reaches the server but not the container.
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 16
    encrypted             = true
    delete_on_termination = true
    tags                  = local.tags
  }

  lifecycle {
    ignore_changes = [ami, user_data_base64]
  }

  # Setup downloads packages as soon as it boots.
  depends_on = [
    aws_route.internet,
    aws_route_table_association.public,
    aws_vpc_security_group_egress_rule.tcp,
    aws_vpc_security_group_egress_rule.udp,
  ]
}
