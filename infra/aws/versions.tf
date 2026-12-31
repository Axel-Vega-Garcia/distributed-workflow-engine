terraform {
  required_version = "= 1.14.3"
  backend "local" {
    path          = "private/terraform.tfstate"
    workspace_dir = "private/workspaces"
  }
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.28.0"
    }
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = local.tags
  }
}

variable "account_id" {
  description = "Expected disposable benchmark account. Reject credentials for other accounts."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Use a 12-digit account ID."
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
  validation {
    condition     = var.region == "us-east-1"
    error_message = "This benchmark and cost model target us-east-1."
  }
}

variable "suffix" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,11}$", var.suffix))
    error_message = "Use 3–12 lowercase alphanumeric characters starting with a letter."
  }
}

variable "admin_cidr" {
  description = "Operator public IPv4 address with a /32 prefix."
  type        = string
  validation {
    condition     = can(cidrnetmask(var.admin_cidr)) && endswith(var.admin_cidr, "/32")
    error_message = "Supply one IPv4 /32. Broad access is disabled."
  }
}

locals {
  name = "dwe-bench-${var.suffix}"
  tags = {
    Project     = "distributed-workflow-engine"
    Environment = local.name
    ManagedBy   = "terraform"
  }
  zones   = { for i, az in ["a", "b"] : "${var.region}${az}" => i }
  primary = "${var.region}a"
}
