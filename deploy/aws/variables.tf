variable "home_ip" {
  description = "Public IPv4 address of the home network, the only one that can reach Tailscale's port."
  type        = string

  validation {
    condition     = can(cidrhost("${var.home_ip}/32", 0))
    error_message = "home_ip must be a single IPv4 address."
  }
}

variable "extra_tcp_ports" {
  description = "Outbound TCP ports for custom destinations, besides 443 and 1935."
  type        = list(number)
  default     = []

  validation {
    condition     = !contains(var.extra_tcp_ports, 80)
    error_message = "Port 80 stays closed: nothing on the server may use plain HTTP."
  }
}

locals {
  # 443: RTMPS, Tailscale, packages and the image. 1935: RTMP destinations.
  tcp_ports = distinct(concat([443, 1935], var.extra_tcp_ports))
}

variable "emergency_console" {
  description = "Allow a shell from the AWS web console (Session Manager), for when Tailscale is down."
  type        = bool
  default     = true
}

variable "shutdown_after_hours" {
  description = "Hours after launch from which an idle server shuts itself down for good."
  type        = number
  default     = 12

  validation {
    condition     = var.shutdown_after_hours >= 0 && floor(var.shutdown_after_hours) == var.shutdown_after_hours
    error_message = "shutdown_after_hours must be a whole number, 0 or more."
  }
}
