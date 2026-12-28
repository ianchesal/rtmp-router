# A network of its own, closed except for the rules at the end.

resource "aws_vpc" "main" {
  cidr_block = "10.90.0.0/24"
  tags       = { Name = "rtmp-router" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_subnet" "public" {
  vpc_id     = aws_vpc.main.id
  cidr_block = "10.90.0.0/24"
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
}

resource "aws_route" "internet" {
  route_table_id         = aws_route_table.public.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.main.id
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# Declared without rules, which removes the ones AWS creates it with.
resource "aws_default_security_group" "closed" {
  vpc_id = aws_vpc.main.id
}

resource "aws_security_group" "router" {
  name        = "rtmp-router"
  description = "Tailscale from home, and what the server needs outbound"
  vpc_id      = aws_vpc.main.id
}

# The only way in. Tailscale ignores packets which are not authenticated.
resource "aws_vpc_security_group_ingress_rule" "tailscale" {
  security_group_id = aws_security_group.router.id
  description       = "Tailscale from home"
  ip_protocol       = "udp"
  from_port         = 41641
  to_port           = 41641
  cidr_ipv4         = "${var.home_ip}/32"
}

# 443: RTMPS, Tailscale, packages and the image. 1935: RTMP destinations.
resource "aws_vpc_security_group_egress_rule" "tcp" {
  for_each = toset([for port in concat([443, 1935], var.extra_tcp_ports) : tostring(port)])

  security_group_id = aws_security_group.router.id
  description       = "Outbound TCP ${each.value}"
  ip_protocol       = "tcp"
  from_port         = tonumber(each.value)
  to_port           = tonumber(each.value)
  cidr_ipv4         = "0.0.0.0/0"
}

# Tailscale connects to whichever port the other device is using.
resource "aws_vpc_security_group_egress_rule" "udp" {
  security_group_id = aws_security_group.router.id
  description       = "Outbound UDP for Tailscale"
  ip_protocol       = "udp"
  from_port         = 0
  to_port           = 65535
  cidr_ipv4         = "0.0.0.0/0"
}
