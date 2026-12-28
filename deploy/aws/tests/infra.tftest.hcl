# The lockdown, checked without an AWS account. test_terraform_source.py covers what must be absent.

mock_provider "aws" {}
mock_provider "tailscale" {}

variables {
  home_ip = "203.0.113.10"

  # The defaults, as terraform would otherwise take these from your terraform.tfvars.
  extra_tcp_ports      = []
  emergency_console    = true
  shutdown_after_hours = 12
}

run "ingress" {
  command = apply

  assert {
    condition = (
      aws_vpc_security_group_ingress_rule.tailscale.ip_protocol == "udp"
      && aws_vpc_security_group_ingress_rule.tailscale.from_port == 41641
      && aws_vpc_security_group_ingress_rule.tailscale.to_port == 41641
    )
    error_message = "The inbound rule must be UDP 41641 only."
  }

  assert {
    condition     = aws_vpc_security_group_ingress_rule.tailscale.cidr_ipv4 == "203.0.113.10/32"
    error_message = "The inbound rule must allow the home address only."
  }
}

run "egress" {
  command = apply

  assert {
    condition     = toset([for r in aws_vpc_security_group_egress_rule.tcp : r.from_port]) == toset([443, 1935])
    error_message = "Outbound TCP must be 443 and 1935."
  }

  assert {
    condition     = alltrue([for r in aws_vpc_security_group_egress_rule.tcp : r.from_port == r.to_port && r.ip_protocol == "tcp"])
    error_message = "Each outbound TCP rule must open one port."
  }

  assert {
    condition     = aws_vpc_security_group_egress_rule.udp.ip_protocol == "udp"
    error_message = "Tailscale needs outbound UDP."
  }
}

run "egress_extra" {
  command = apply

  variables {
    extra_tcp_ports = [1936]
  }

  assert {
    condition     = toset([for r in aws_vpc_security_group_egress_rule.tcp : r.from_port]) == toset([443, 1935, 1936])
    error_message = "extra_tcp_ports must be opened outbound."
  }
}

run "instance" {
  command = apply

  assert {
    condition     = aws_instance.router.instance_type == "t3.small"
    error_message = "The instance must be a t3.small."
  }

  assert {
    condition     = aws_instance.router.iam_instance_profile == "rtmp-router-console"
    error_message = "The only role allowed is the emergency console's."
  }

  assert {
    condition = (
      aws_instance.router.metadata_options[0].http_tokens == "required"
      && aws_instance.router.metadata_options[0].http_put_response_hop_limit == 1
    )
    error_message = "IMDSv2 must be required, and out of the container's reach."
  }

  assert {
    condition = (
      aws_instance.router.root_block_device[0].encrypted
      && aws_instance.router.root_block_device[0].delete_on_termination
      && aws_instance.router.root_block_device[0].tags["Project"] == "rtmp-router"
    )
    error_message = "The disk must be encrypted, tagged, and deleted with the instance."
  }

  assert {
    condition     = aws_instance.router.instance_initiated_shutdown_behavior == "terminate"
    error_message = "Powering off must terminate the instance."
  }
}

run "console_off" {
  command = apply

  variables {
    emergency_console = false
  }

  assert {
    condition     = local.instance_profile == null
    error_message = "With the console off, the instance must have no role."
  }
}

run "join_key" {
  command = apply

  assert {
    condition = (
      !tailscale_tailnet_key.join.reusable
      && !tailscale_tailnet_key.join.ephemeral
      && tailscale_tailnet_key.join.preauthorized
      && tailscale_tailnet_key.join.expiry == 3600
      && tailscale_tailnet_key.join.tags == toset(["tag:rtmp-router"])
    )
    error_message = "The join key must be single-use, tagged, and expire in an hour."
  }
}

run "rejects_a_range" {
  command = plan

  variables {
    home_ip = "203.0.113.0/24"
  }

  expect_failures = [var.home_ip]
}

run "rejects_text" {
  command = plan

  variables {
    home_ip = "nope"
  }

  expect_failures = [var.home_ip]
}

run "rejects_port_80" {
  command = plan

  variables {
    extra_tcp_ports = [80]
  }

  expect_failures = [var.extra_tcp_ports]
}

run "server_setup" {
  command = apply

  assert {
    condition     = startswith(local.user_data, "#cloud-config\n") && can(yamldecode(local.user_data).write_files)
    error_message = "cloud-init must be valid, and write the server's files."
  }

  # AWS allows 16 KB before base64, which is about 21,800 characters after it.
  assert {
    condition     = length(base64gzip(local.user_data)) < 21000
    error_message = "cloud-init is too big for AWS."
  }

  assert {
    condition     = strcontains(local.nftables, "ip saddr 203.0.113.10 udp dport 41641 accept") && strcontains(local.nftables, "policy drop")
    error_message = "The host firewall must drop everything but Tailscale from home."
  }

  assert {
    condition     = !strcontains(local.nftables, "flush ruleset")
    error_message = "Flushing the ruleset would erase Docker's and Tailscale's rules."
  }
}
