output "instance_id" {
  value = aws_instance.router.id
}

output "public_ip" {
  value = aws_instance.router.public_ip
}
