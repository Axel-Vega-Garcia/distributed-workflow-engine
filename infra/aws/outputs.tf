output "deployment" {
  description = "Identifiers for deployment. No secret values."
  value = {
    account           = var.account_id
    region            = var.region
    cluster           = aws_eks_cluster.bench.name
    vpc               = aws_vpc.bench.id
    host              = aws_db_instance.bench.address
    master_secret_arn = aws_db_instance.bench.master_user_secret[0].secret_arn
    repositories      = { for name, repo in aws_ecr_repository.app : name => repo.repository_url }
  }
}
