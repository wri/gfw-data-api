# Require TF version to be same as or greater than 0.12.24
terraform {
  backend "s3" {
    region  = "us-east-1"
    key     = "wri__gfw-data-api.tfstate"
    encrypt = true
  }
}


# some local
locals {
  bucket_suffix   = var.environment == "production" ? "" : "-${var.environment}"
  tf_state_bucket = "gfw-terraform${local.bucket_suffix}"
  tags            = data.terraform_remote_state.core.outputs.tags
  fargate_tags = merge(
    {
      Job = "Data-API Service",
  }, local.tags)
  name_suffix           = terraform.workspace == "default" ? "" : "-${terraform.workspace}"
  project               = "gfw-data-api"
  aurora_instance_class = data.terraform_remote_state.core.outputs.aurora_cluster_instance_class
  aurora_max_vcpus      = local.aurora_instance_class == "db.t3.medium" ? 2 : local.aurora_instance_class == "db.r6g.large" ? 2 : local.aurora_instance_class == "db.r6g.xlarge" ? 4 : local.aurora_instance_class == "db.r6g.2xlarge" ? 8 : local.aurora_instance_class == "db.r6g.4xlarge" ? 16 : local.aurora_instance_class == "db.r6g.8xlarge" ? 32 : local.aurora_instance_class == "db.r6g.16xlarge" ? 64 : local.aurora_instance_class == "db.r5.large" ? 2 : local.aurora_instance_class == "db.r5.xlarge" ? 4 : local.aurora_instance_class == "db.r5.2xlarge" ? 8 : local.aurora_instance_class == "db.r5.4xlarge" ? 16 : local.aurora_instance_class == "db.r5.8xlarge" ? 32 : local.aurora_instance_class == "db.r5.12xlarge" ? 48 : local.aurora_instance_class == "db.r5.16xlarge" ? 64 : local.aurora_instance_class == "db.r5.24xlarge" ? 96 : ""
  service_url           = var.environment == "dev" ? "http://${local.lb_dns_name}:${data.external.generate_port[0].result["port"]}" : var.service_url
  # The container_registry module only pushes a new Docker image if the docker hash
  # computed by its hash.sh script has changed. So, we make the container tag exactly
  # be that hash. Therefore, we will know that either the previous docker with the
  # same contents and tag will already exist, if nothing has changed in the docker
  # image, or the container registry module will push a new docker with the tag we
  # want.
  container_tag = lookup(data.external.hash.result, "hash")
  lb_dns_name   = coalesce(module.fargate_autoscaling.lb_dns_name, var.lb_dns_name)
}

# Docker image for FastAPI app
module "app_docker_image" {
  source       = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/container_registry?ref=v0.4.2.13"
  image_name   = substr(lower("${local.project}${local.name_suffix}"), 0, 64)
  root_dir     = "${path.root}/../"
  tag          = local.container_tag
  force_delete = var.force_delete_ecr_repos
}

# Docker image for PixETL Batch jobs, built for amd64 and arm64 under one tag:
# pixETL jobs run it on Graviton (general_nvme), resample jobs on x86
# (data_lake_writer). hash_script hashes only batch/ and the platforms.
module "batch_pixetl_image" {
  source          = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/container_registry?ref=v0.4.2.21"
  image_name      = substr(lower("${local.project}-pixetl${local.name_suffix}"), 0, 64)
  root_dir        = "${path.root}/../"
  docker_path     = "batch"
  docker_filename = "pixetl.dockerfile"
  push_script     = "${path.root}/scripts/buildx_push_multiarch.sh"
  hash_script     = "${path.root}/scripts/hash_multiarch.sh"
  force_delete    = var.force_delete_ecr_repos
}

# Docker image for all Batch jobs except those requiring PixETL, built for amd64
# and arm64 under one tag, like batch_pixetl_image: jobs on the on-demand, pixetl
# and tile_cache queues run it on Graviton, all others on x86.
module "batch_universal_image" {
  source          = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/container_registry?ref=v0.4.2.21"
  image_name      = substr(lower("${local.project}-universal${local.name_suffix}"), 0, 64)
  root_dir        = "${path.root}/../"
  docker_path     = "batch"
  docker_filename = "universal_batch.dockerfile"
  push_script     = "${path.root}/scripts/buildx_push_multiarch.sh"
  hash_script     = "${path.root}/scripts/hash_multiarch.sh"
  # Only force delete ECR repos in dev, just in case
  force_delete = var.force_delete_ecr_repos
}

module "fargate_autoscaling" {
  source                       = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/fargate_autoscaling?ref=v0.4.2.13"
  project                      = local.project
  name_suffix                  = local.name_suffix
  tags                         = local.fargate_tags
  vpc_id                       = data.terraform_remote_state.core.outputs.vpc_id
  private_subnet_ids           = data.terraform_remote_state.core.outputs.private_subnet_ids
  public_subnet_ids            = data.terraform_remote_state.core.outputs.public_subnet_ids
  container_name               = var.container_name
  container_port               = var.container_port
  desired_count                = var.desired_count
  fargate_cpu                  = var.fargate_cpu
  fargate_memory               = var.fargate_memory
  load_balancer_arn            = var.load_balancer_arn
  load_balancer_security_group = var.load_balancer_security_group
  listener_port                = var.environment == "dev" ? data.external.generate_port[0].result.port : var.listener_port
  auto_scaling_cooldown        = var.auto_scaling_cooldown
  auto_scaling_max_capacity    = var.auto_scaling_max_capacity
  auto_scaling_max_cpu_util    = var.auto_scaling_max_cpu_util
  auto_scaling_min_capacity    = var.auto_scaling_min_capacity
  //  acm_certificate_arn       = var.environment == "dev" ? null : data.terraform_remote_state.core.outputs.acm_certificate
  security_group_ids = [data.terraform_remote_state.core.outputs.postgresql_security_group_id]
  task_role_policies = [
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    aws_iam_policy.run_batch_jobs.arn,
    aws_iam_policy.s3_read_only.arn,
    aws_iam_policy.lambda_invoke.arn,
    aws_iam_policy.iam_api_gateway_policy.arn,
    aws_iam_policy.read_gcs_secret.arn,
    data.terraform_remote_state.tile_cache.outputs.ecs_update_service_policy_arn,
    aws_iam_policy.tile_cache_bucket_policy.arn,
    data.terraform_remote_state.tile_cache.outputs.cloudfront_invalidation_policy_arn,
    aws_iam_policy.step_function_policy.arn,
  ]
  task_execution_role_policies = [
    aws_iam_policy.query_batch_jobs.arn,
    aws_iam_policy.read_new_relic_secret.arn,
    aws_iam_policy.read_rw_api_key_secret.arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_read-gfw-api-token_policy_arn
  ]
  container_definition = data.template_file.container_definition.rendered
}

# Create compute environment for DB writer
# Using instance types with 1 core only, and EC2 instances (not SPOT).
module "batch_aurora_writer" {
  source = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/compute_environment?ref=v0.4.2.13"
  ecs_role_policy_arns = [
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    aws_iam_policy.query_batch_jobs.arn,
    aws_iam_policy.s3_read_only.arn
  ]
  instance_types = [
    "c6a.large", "c6i.large", "c5a.large", "c5.large", "c4.large",
    "m6a.large", "m6i.large", "m5a.large", "m5.large", "m4.large"
  ]
  # "a1.medium" works but needs special ARM docker file
  # currently not supported but want to have "m6g.medium", "t2.nano", "t2.micro", "t2.small"
  key_pair  = var.key_pair
  max_vcpus = local.aurora_max_vcpus
  project   = local.project
  security_group_ids = [
    data.terraform_remote_state.core.outputs.default_security_group_id,
    data.terraform_remote_state.core.outputs.postgresql_security_group_id
  ]
  subnets                  = data.terraform_remote_state.core.outputs.private_subnet_ids
  suffix                   = local.name_suffix
  tags                     = merge(local.tags, {Job = "Aurora Writer",})
  use_ephemeral_storage    = false
  ebs_volume_size          = 60
  compute_environment_name = "aurora_sql_writer"
  launch_type              = "EC2"
}


# Create compute environment for data lake writing, resampling, and vector tile cache jobs
# Currently does EC2 instances, not spot instances.
module "batch_data_lake_writer" {
  source = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/compute_environment?ref=v0.4.2.13"
  ecs_role_policy_arns = [
    aws_iam_policy.query_batch_jobs.arn,
    aws_iam_policy.s3_read_only.arn,
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    data.terraform_remote_state.tile_cache.outputs.tile_cache_bucket_write_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_read-gfw-gee-export_policy_arn
  ]
  key_pair  = var.key_pair
  max_vcpus = var.data_lake_max_vcpus
  project   = local.project
  security_group_ids = [
    data.terraform_remote_state.core.outputs.default_security_group_id,
    data.terraform_remote_state.core.outputs.postgresql_security_group_id
  ]
  subnets               = data.terraform_remote_state.core.outputs.private_subnet_ids
  suffix                = local.name_suffix
  tags                  = merge(local.tags, {Job = "Datalake/pixetl/tile-cache",} )
  use_ephemeral_storage = true
  launch_type              = "EC2"
  instance_types           = var.data_lake_writer_instance_types
  compute_environment_name = "data_lake_writer"
}

# Graviton (arm64) m-family instances with local NVMe: the only compute
# environment of the pixetl and tile_cache (raster tile caches) queues. Their
# jobs must fit one of its instance types (pixETL jobs: pixetl_job_vcpus and
# pixetl_job_memory; raster tile caches: RasterTileCacheJob) or they wait in
# RUNNABLE.
# BEST_FIT_PROGRESSIVE falls back to other sizes and types when the cheapest
# one that fits is unavailable.
module "batch_general_nvme" {
  source       = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/compute_environment?ref=v0.4.2.22"
  architecture = "arm64"
  ecs_role_policy_arns = [
    aws_iam_policy.query_batch_jobs.arn,
    aws_iam_policy.s3_read_only.arn,
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    data.terraform_remote_state.tile_cache.outputs.tile_cache_bucket_write_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_read-gfw-gee-export_policy_arn
  ]
  key_pair  = var.key_pair
  max_vcpus = var.general_nvme_max_vcpus
  project   = local.project
  security_group_ids = [
    data.terraform_remote_state.core.outputs.default_security_group_id,
    data.terraform_remote_state.core.outputs.postgresql_security_group_id
  ]
  subnets                  = data.terraform_remote_state.core.outputs.private_subnet_ids
  suffix                   = local.name_suffix
  tags                     = merge(local.tags, { Job = "pixetl" })
  use_ephemeral_storage    = true
  launch_type              = "EC2"
  instance_types           = var.general_nvme_instance_types
  allocation_strategy      = "BEST_FIT_PROGRESSIVE"
  compute_environment_name = "general_nvme"
}

# Graviton (arm64) compute environment for the on-demand queue: cogify jobs, and
# the NDJSON export for static vector tile caches. Batch doesn't allow mixing
# architectures in a queue, so all of its jobs run on arm64.
# Should always use EC2 instances, since jobs run for so long.
# The AMI is pinned because changing it replaces the compute environment, which
# terminates running jobs.
module "batch_cogify" {
  source       = "git::https://github.com/wri/gfw-terraform-modules.git//terraform/modules/compute_environment?ref=v0.4.2.23"
  architecture = "arm64"
  ami_id       = var.cogify_ami_id
  ecs_role_policy_arns = [
    aws_iam_policy.query_batch_jobs.arn,
    aws_iam_policy.s3_read_only.arn,
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_read-gfw-gee-export_policy_arn
  ]
  key_pair  = var.key_pair
  max_vcpus = var.data_lake_max_vcpus
  project   = local.project
  security_group_ids = [
    data.terraform_remote_state.core.outputs.default_security_group_id,
    data.terraform_remote_state.core.outputs.postgresql_security_group_id
  ]
  subnets                  = data.terraform_remote_state.core.outputs.private_subnet_ids
  suffix                   = local.name_suffix
  tags                     = merge(local.tags, {Job = "COGify",}, )
  use_ephemeral_storage    = true
  launch_type              = "EC2"
  instance_types           = var.cogify_instance_types
  allocation_strategy      = "BEST_FIT_PROGRESSIVE"
  compute_environment_name = "batch_cogify"
}

# Create aurora, aurora_fast, data_lake, pixetl, tile cache, and ondemand job queues.
module "batch_job_queues" {
  source                             = "./modules/batch"
  aurora_compute_environment_arn     = module.batch_aurora_writer.arn
  data_lake_compute_environment_arn  = module.batch_data_lake_writer.arn
  pixetl_compute_environment_arn     = module.batch_general_nvme.arn
  tile_cache_compute_environment_arn = module.batch_general_nvme.arn
  cogify_compute_environment_arn     = module.batch_cogify.arn
  environment                        = var.environment
  name_suffix                        = local.name_suffix
  project                            = local.project
  gdal_repository_url                = "${module.batch_universal_image.repository_url}:latest"
  pixetl_repository_url              = "${module.batch_pixetl_image.repository_url}:latest"
  postgres_repository_url            = "${module.batch_universal_image.repository_url}:latest"
  tile_cache_repository_url          = "${module.batch_universal_image.repository_url}:latest"
  iam_policy_arn = [
    "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess",
    aws_iam_policy.query_batch_jobs.arn,
    data.terraform_remote_state.core.outputs.iam_policy_s3_write_data-lake_arn,
    data.terraform_remote_state.tile_cache.outputs.tile_cache_bucket_write_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-reader_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_postgresql-writer_policy_arn,
    data.terraform_remote_state.core.outputs.secrets_read-gfw-gee-export_policy_arn
  ]
  aurora_max_vcpus = local.aurora_max_vcpus
  gcs_secret       = data.terraform_remote_state.core.outputs.secrets_read-gfw-gee-export_arn
}

module "api_gateway" {
  count                   = var.api_gateway_id == "" ? 1 : 0
  source                  = "./modules/api_gateway/gateway"
  lb_dns_name             = local.lb_dns_name
  api_gateway_role_policy = data.template_file.api_gateway_role_policy.rendered
  lambda_role_policy      = data.template_file.lambda_role_policy.rendered
  cloudwatch_policy       = data.local_file.cloudwatch_log_policy.content
  lambda_invoke_policy    = data.local_file.iam_lambda_invoke.content
  api_gateway_usage_plans = var.api_gateway_usage_plans
  service_url             = var.service_url
}
