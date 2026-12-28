output "instance_id" {
  value = aws_instance.router.id
}

output "public_ip" {
  value = aws_instance.router.public_ip
}

output "shutdown_after_hours" {
  value = var.shutdown_after_hours
}

output "tcp_ports" {
  value = local.tcp_ports
}
