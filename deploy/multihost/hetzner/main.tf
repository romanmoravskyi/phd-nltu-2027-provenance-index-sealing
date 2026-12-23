# Machines, private network, firewall and placement group for the multi-machine rig.
#
# Private addresses are fixed so the harness arguments are known before the machines exist:
#   10.0.0.2 service (OpenSearch, Flink JobManager; Kafka + ZooKeeper and Prometheus by default)
#   10.0.0.3, .4, .5 workers 1..3 (one TaskManager each)
#   10.0.0.6 driver (load generator + harness; the machine you log in to)
#   10.0.0.7 optional Kafka + ZooKeeper machine (var.kafka_separate)
# Traffic on the private network is not filtered by Hetzner firewalls; the firewall below closes the
# public interfaces to everything but SSH from var.admin_cidrs and ping (ICMP) from anywhere. The services listen on
# all interfaces, so this firewall is what keeps Kafka, OpenSearch and Flink off the internet.

locals {
  labels = { project = "provenance-index-sealing", rig = "pav2mh" }

  subnet = "10.0.0.0/24"
  ip = {
    service = "10.0.0.2"
    workers = ["10.0.0.3", "10.0.0.4", "10.0.0.5"]
    driver  = "10.0.0.6"
    kafka   = "10.0.0.7"
  }
}

data "hcloud_ssh_key" "admin" {
  name = var.ssh_key_name
}

# Key the driver uses to reach every machine's Docker over SSH (docker -H ssh://root@10.0.0.x).
# Created per rig. The private half is in the Terraform state (gitignored), in the driver's user data at Hetzner
# and on the driver.
resource "tls_private_key" "cluster" {
  algorithm = "ED25519"
}

resource "hcloud_network" "rig" {
  name     = "pav2mh-net"
  ip_range = "10.0.0.0/16"
  labels   = local.labels
}

resource "hcloud_network_subnet" "rig" {
  network_id   = hcloud_network.rig.id
  type         = "cloud"
  network_zone = var.network_zone
  ip_range     = local.subnet
}

resource "hcloud_placement_group" "rig" {
  name   = "pav2mh-spread"
  type   = "spread"
  labels = local.labels
}

resource "hcloud_firewall" "rig" {
  name   = "pav2mh-public"
  labels = local.labels

  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "22"
    source_ips = var.admin_cidrs
  }

  rule {
    direction  = "in"
    protocol   = "icmp"
    source_ips = ["0.0.0.0/0", "::/0"]
  }
}

locals {
  node_cloud_init = templatefile("${path.module}/cloud-init.yaml.tftpl", {
    role                = "node"
    cluster_public_key  = trimspace(tls_private_key.cluster.public_key_openssh)
    cluster_private_key = ""
    hypercare_py        = ""
    hypercare_queue_svc = ""
  })
  driver_cloud_init = templatefile("${path.module}/cloud-init.yaml.tftpl", {
    role                = "driver"
    cluster_public_key  = trimspace(tls_private_key.cluster.public_key_openssh)
    cluster_private_key = tls_private_key.cluster.private_key_openssh
    # Hypercare (../hypercare/): the queue runner and status tool, gzip+base64 so the user data stays under
    # Hetzner's 32 KiB. Auto-destroy is off (AUTO_DESTROY=0), so no API token and no guard timer are
    # installed; the guard units in ../hypercare/ are for a setup that switches it on by hand.
    hypercare_py        = base64gzip(replace(file("${path.module}/../hypercare/hypercare.py"), "\r", ""))
    hypercare_queue_svc = base64gzip(replace(file("${path.module}/../hypercare/pav2mh-queue.service"), "\r", ""))
  })

  servers = merge(
    {
      service = { type = var.service_type, ip = local.ip.service, role = "service", cloud_init = local.node_cloud_init }
      driver  = { type = var.driver_type, ip = local.ip.driver, role = "driver", cloud_init = local.driver_cloud_init }
    },
    { for i in range(var.worker_count) : "worker-${i + 1}" => {
      type = var.worker_type, ip = local.ip.workers[i], role = "worker", cloud_init = local.node_cloud_init
    } },
    var.kafka_separate ? {
      kafka = { type = var.kafka_type, ip = local.ip.kafka, role = "kafka", cloud_init = local.node_cloud_init }
    } : {}
  )
}

resource "hcloud_server" "node" {
  for_each = local.servers

  name               = "pav2mh-${each.key}"
  server_type        = each.value.type
  image              = var.image
  location           = var.location
  ssh_keys           = [data.hcloud_ssh_key.admin.id]
  placement_group_id = hcloud_placement_group.rig.id
  firewall_ids       = [hcloud_firewall.rig.id]
  user_data          = each.value.cloud_init
  labels             = merge(local.labels, { role = each.value.role })

  public_net {
    ipv4_enabled = true # image pulls and package installs; closed by the firewall
    ipv6_enabled = true
  }

  network {
    network_id = hcloud_network.rig.id
    ip         = each.value.ip
  }

  depends_on = [hcloud_network_subnet.rig]
}
