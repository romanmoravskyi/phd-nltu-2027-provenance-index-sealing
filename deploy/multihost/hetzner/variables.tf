# Default layout, the one of the published cloud runs: 3 workers and 1 service machine on CCX23 (4 dedicated
# vCPU, 16 GB), the driver on CPX42 (8 shared vCPU, 16 GB), Helsinki, one private network. That is 16 dedicated
# vCPU; the optional Kafka machine (CCX13, 2 dedicated vCPU) makes it 18. A Hetzner account has a limit on
# dedicated vCPU: check that yours allows it.

variable "location" {
  type    = string
  default = "hel1"
}

variable "network_zone" {
  description = "Network zone of the location (hel1, fsn1, nbg1 are all eu-central)."
  type        = string
  default     = "eu-central"
}

variable "image" {
  type    = string
  default = "ubuntu-24.04"
}

variable "worker_count" {
  description = "TaskManager machines. 1, 2 or 3; each runs one TaskManager with 4 slots."
  type        = number
  default     = 3
  validation {
    condition     = var.worker_count >= 1 && var.worker_count <= 3
    error_message = "worker_count must be 1, 2 or 3 (main.tf has three private worker addresses)."
  }
}

variable "worker_type" {
  type    = string
  default = "ccx23"
}

variable "service_type" {
  type    = string
  default = "ccx23"
}

variable "driver_type" {
  type    = string
  default = "cpx42"
}

variable "kafka_separate" {
  description = "Kafka + ZooKeeper on their own machine, for when the service machine is saturated."
  type        = bool
  default     = false
}

variable "kafka_type" {
  type    = string
  default = "ccx13"
}

variable "ssh_key_name" {
  description = "Name of an SSH key that is already in your Hetzner Cloud project. Referenced, never created. Its private key is what Initialize-Driver.ps1 and Watch-Rig.ps1 take as -IdentityFile."
  type        = string
}

variable "admin_cidrs" {
  description = "Public addresses allowed to reach port 22 (your own IP as x.x.x.x/32). Everything else on the public interfaces is closed, except ping (ICMP)."
  type        = list(string)
  validation {
    condition     = length(var.admin_cidrs) > 0
    error_message = "Give at least one admin CIDR, e.g. [\"203.0.113.7/32\"], or nobody can log in."
  }
}
