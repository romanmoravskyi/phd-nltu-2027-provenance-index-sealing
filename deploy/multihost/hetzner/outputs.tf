locals {
  worker_ips   = [for i in range(var.worker_count) : local.ip.workers[i]]
  docker_hosts = [for ip in local.worker_ips : "ssh://root@${ip}"]
  kafka_args   = var.kafka_separate ? " -KafkaAddr ${local.ip.kafka} -KafkaDockerHost ssh://root@${local.ip.kafka}" : ""
}

output "public_ipv4" {
  description = "Public addresses (SSH from admin_cidrs only). Log in to the driver."
  value       = { for k, s in hcloud_server.node : k => s.ipv4_address }
}

output "private_ip" {
  value = { for k, s in local.servers : k => s.ip }
}

output "server_types" {
  description = "Machine types, for the harness arguments -ServiceMachine, -WorkerMachine and -DriverMachine."
  value       = { for k, s in hcloud_server.node : k => s.server_type }
}

output "harness_rig_args" {
  description = "Rig arguments for Run-EpisodeSeal.ps1 -Rig multihost / Reset-MultiHostInfra.ps1, run inside the driver container."
  value = join(" ", [
    "-ServiceAddr ${local.ip.service} -ServiceDockerHost ssh://root@${local.ip.service}",
    "-WorkerAddrs ${join(",", local.worker_ips)} -WorkerDockerHosts ${join(",", local.docker_hosts)}${local.kafka_args}",
  ])
}

output "next_steps" {
  value = <<-EOT
    1. ssh root@<driver public ip>; wait for /var/lib/pav2mh-ready on every machine (cloud-init, a few minutes);
       /var/lib/pav2mh-failed instead names the failed step (log: /var/log/pav2mh-bootstrap.log).
    2. Put the runs into a queue file (deploy/multihost/hypercare/queue.example.txt; its common "*" line takes
       the harness_rig_args output). On the local machine, build the job jar, commit your changes and run
       deploy/multihost/Initialize-Driver.ps1 -DriverAddr <driver public ip> -Queue <file> -Start.
       It sends this repository and the jar to the driver and starts the queue as a systemd unit there.
    3. Watch the runs and copy the results with
       deploy/multihost/hypercare/Watch-Rig.ps1 -DriverAddr <driver public ip>; `hypercare status` on the driver.
       (Interactive alternative on the driver: docker compose -f .../compose.driver.yml run --rm driver.)
    4. terraform destroy when the session ends: servers are billed while they exist, even powered off.
  EOT
}
