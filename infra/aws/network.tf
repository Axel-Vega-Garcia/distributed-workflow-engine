resource "aws_vpc" "bench" {
  cidr_block           = "10.74.0.0/16"
  enable_dns_hostnames = true
  enable_dns_support   = true
  tags                 = { Name = local.name }
}

# The main route table remains local-only for RDS and EKS control plane ENIs.
resource "aws_subnet" "private" {
  for_each          = local.zones
  vpc_id            = aws_vpc.bench.id
  availability_zone = each.key
  cidr_block        = cidrsubnet(aws_vpc.bench.cidr_block, 8, each.value + 1)
  tags              = { Name = "${local.name}-private-${each.key}" }
}

resource "aws_subnet" "nodes" {
  vpc_id                  = aws_vpc.bench.id
  availability_zone       = local.primary
  cidr_block              = cidrsubnet(aws_vpc.bench.cidr_block, 8, 10)
  map_public_ip_on_launch = true
  tags                    = { Name = "${local.name}-nodes" }
}

resource "aws_internet_gateway" "nodes" {
  vpc_id = aws_vpc.bench.id
  tags   = { Name = local.name }
}

resource "aws_route_table" "nodes" {
  vpc_id = aws_vpc.bench.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.nodes.id
  }
  tags = { Name = "${local.name}-nodes" }
}

resource "aws_route_table_association" "nodes" {
  subnet_id      = aws_subnet.nodes.id
  route_table_id = aws_route_table.nodes.id
}

resource "aws_security_group" "database" {
  vpc_id      = aws_vpc.bench.id
  name        = "${local.name}-postgres"
  description = "Only PostgreSQL from this benchmark EKS security group"
}

resource "aws_vpc_security_group_ingress_rule" "postgres" {
  security_group_id            = aws_security_group.database.id
  referenced_security_group_id = aws_eks_cluster.bench.vpc_config[0].cluster_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}
