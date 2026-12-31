resource "aws_db_subnet_group" "bench" {
  name       = local.name
  subnet_ids = [for s in aws_subnet.private : s.id]
}

# Deliberately disposable. Retain no snapshots or automated backups.
resource "aws_db_instance" "bench" {
  identifier                  = local.name
  engine                      = "postgres"
  engine_version              = "17"
  engine_lifecycle_support    = "open-source-rds-extended-support-disabled"
  instance_class              = "db.t4g.micro"
  allocated_storage           = 20
  storage_type                = "gp3"
  storage_encrypted           = true
  multi_az                    = false
  availability_zone           = local.primary
  db_subnet_group_name        = aws_db_subnet_group.bench.name
  vpc_security_group_ids      = [aws_security_group.database.id]
  publicly_accessible         = false
  db_name                     = "workflow"
  username                    = "dwe_bootstrap"
  manage_master_user_password = true
  backup_retention_period     = 0
  skip_final_snapshot         = true
  delete_automated_backups    = true
}

resource "aws_ecr_repository" "app" {
  for_each             = toset(["coordinator", "worker"])
  name                 = "${local.name}/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = false
  encryption_configuration {
    encryption_type = "AES256"
  }
}
