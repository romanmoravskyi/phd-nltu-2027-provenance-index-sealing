# Hetzner Cloud machines for the multi-machine rig.
#
# The API token is in no file of this repository: the provider reads HCLOUD_TOKEN from the environment
# (Set-HcloudToken.ps1 copies it from the config file of the hcloud CLI into the current shell only).
#
#   terraform init
#   terraform plan                      # free, reads the API only
#   terraform apply                     # creates billed servers
#   terraform destroy                   # after every session; a powered-off server is still billed
terraform {
  required_version = ">= 1.6"
  required_providers {
    hcloud = {
      source  = "hetznercloud/hcloud"
      version = "~> 1.49"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.0"
    }
  }
}

provider "hcloud" {}
