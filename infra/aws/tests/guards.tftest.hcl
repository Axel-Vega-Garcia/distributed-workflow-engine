# Offline structural checks. No provider credentials or real resources.
mock_provider "aws" {}

variables {
  account_id = "123456789012"
  suffix     = "fixture"
  admin_cidr = "192.0.2.5/32"
}

run "benchmark" {
  command = plan

  assert {
    condition     = aws_eks_node_group.bench.scaling_config[0].min_size == 2 && aws_eks_node_group.bench.scaling_config[0].desired_size == 2
    error_message = "Use two EC2 instances."
  }
  assert {
    condition     = !aws_db_instance.bench.publicly_accessible && aws_db_instance.bench.manage_master_user_password && aws_db_instance.bench.storage_encrypted && length(aws_subnet.private) == 2
    error_message = "Require private, encrypted, managed-password RDS."
  }
  assert {
    condition     = aws_eks_cluster.bench.vpc_config[0].endpoint_private_access && one(aws_eks_cluster.bench.vpc_config[0].public_access_cidrs) == var.admin_cidr
    error_message = "Keep the private API and one operator IP."
  }
  assert {
    condition     = length(aws_ecr_repository.app) == 2 && alltrue([for r in aws_ecr_repository.app : !r.force_delete && r.image_tag_mutability == "IMMUTABLE"])
    error_message = "Require two protected image repositories."
  }
}

run "reject_open_api" {
  command = plan
  variables { admin_cidr = "0.0.0.0/0" }
  expect_failures = [var.admin_cidr]
}
