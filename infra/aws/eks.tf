resource "aws_eks_cluster" "bench" {
  name                          = local.name
  version                       = "1.36"
  role_arn                      = aws_iam_role.eks["cluster"].arn
  bootstrap_self_managed_addons = false
  upgrade_policy {
    support_type = "STANDARD"
  }
  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = true
  }
  vpc_config {
    subnet_ids              = [for s in aws_subnet.private : s.id]
    endpoint_private_access = true
    endpoint_public_access  = true
    public_access_cidrs     = [var.admin_cidr]
  }
  depends_on = [aws_iam_role_policy_attachment.cluster]
}

resource "aws_eks_addon" "cni" {
  cluster_name             = aws_eks_cluster.bench.name
  addon_name               = "vpc-cni"
  configuration_values     = jsonencode({ enableNetworkPolicy = "true" })
  service_account_role_arn = aws_iam_role.cni.arn
  depends_on               = [aws_iam_role_policy_attachment.cni]
}

resource "aws_eks_addon" "proxy" {
  cluster_name = aws_eks_cluster.bench.name
  addon_name   = "kube-proxy"
}

resource "aws_eks_addon" "dns" {
  cluster_name = aws_eks_cluster.bench.name
  addon_name   = "coredns"
  depends_on   = [aws_eks_node_group.bench]
}

# Omitting custom security groups keeps the EKS cluster SG on managed nodes.
resource "aws_launch_template" "nodes" {
  name = local.name
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      encrypted             = true
      delete_on_termination = true
      volume_type           = "gp3"
      volume_size           = 20
    }
  }
  dynamic "tag_specifications" {
    for_each = ["instance", "volume"]
    content {
      resource_type = tag_specifications.value
      tags          = merge(local.tags, { Name = local.name })
    }
  }
}

resource "aws_eks_node_group" "bench" {
  cluster_name    = aws_eks_cluster.bench.name
  node_group_name = local.name
  node_role_arn   = aws_iam_role.eks["nodes"].arn
  subnet_ids      = [aws_subnet.nodes.id]
  ami_type        = "AL2023_x86_64_STANDARD"
  capacity_type   = "ON_DEMAND"
  instance_types  = ["t3.medium"]
  scaling_config {
    desired_size = 2
    min_size     = 2
    max_size     = 2
  }
  launch_template {
    id      = aws_launch_template.nodes.id
    version = aws_launch_template.nodes.latest_version
  }
  depends_on = [
    aws_iam_role_policy_attachment.nodes, aws_iam_role_policy.pull,
    aws_route_table_association.nodes, aws_eks_addon.cni, aws_eks_addon.proxy
  ]
}
