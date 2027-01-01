variable "environment" {
  type        = string
  description = "An environment namespace for the infrastructure."
}

variable "region" {
  default = "us-east-1"
  type    = string
}

variable "container_name" {
  default = "gfw-data-api"
  type    = string
}
variable "container_port" {
  default = 80
  type    = number
}
variable "log_level" {
  type = string
}
variable "log_retention" {
  type    = number
  default = 30
}
variable "desired_count" {
  type = number
}
variable "fargate_cpu" {
  type    = number
  default = 512
}
variable "fargate_memory" {
  type    = number
  default = 2048
}
variable "auto_scaling_cooldown" {
  type    = number
  default = 300
}
variable "auto_scaling_max_capacity" {
  type = number
}
variable "auto_scaling_max_cpu_util" {
  type    = number
  default = 75
}
variable "auto_scaling_min_capacity" {
  type = number
}
variable "key_pair" {
  type = string
}

variable "service_url" {
  type = string
}

variable "rw_api_url" {
  type = string
}

variable "rw_api_key_arn" {
  type        = string
  description = "RW API key ARN"
}

variable "git_sha" {
  type = string
}

variable "lambda_analysis_workspace" {
  type = string
}

variable "data_lake_max_vcpus" {
  type    = number
  default = 576
}

variable "internal_domains" {
  type        = string
  description = "Comma separated list of client domains for which we set first tier rate limiting."
  default     = "*.globalforestwatch.org,globalforestwatch.org,api.resourcewatch.org,my.gfw-mapbuilder.org,resourcewatch.org"
}


#TODO import from core-infrastructure when operational
variable "new_relic_license_key_arn" {
  type        = string
  description = "New Relic license key ARN"
}

variable "load_balancer_arn" {
  type        = string
  default     = ""
  description = "Optional Load Balancer to use for fargate cluster. When left blank, a new LB will be created"
}

variable "load_balancer_security_group" {
  type        = string
  default     = ""
  description = "Optional secuirty group of load balancer with which the task can communicate. Required if load_blancer_arn is not empty"
}

variable "listener_port" {
  type        = number
  description = "The default port the Load Balancer should listen to. Will be ignored when acm_certificate is set."
  default     = 80
}

variable "lb_dns_name" {
  type        = string
  default     = ""
  description = "DNS name of load balancer for API Gateway to forward requests to. API Gateway will first look for one from fargate autoscaling module output before using this."
}

variable "create_cloudfront_distribution" {
  type    = bool
  default = true
}

variable "api_gateway_id" {
  type        = string
  description = "ID of API Gateway instance"
  default     = ""
}

variable "api_gw_internal_app_id" {
  type        = string
  description = "ID of API Gateway usage plan for internal domains"
  default     = ""
}

variable "api_gw_external_app_id" {
  type        = string
  description = "ID of API Gateway usage plan for external domains"
  default     = ""
}

variable "api_gateway_name" {
  type        = string
  description = "Name of API Gateway instance"
  default     = "GFWDataAPIGateway"
}

variable "api_gateway_description" {
  type        = string
  description = "Description of API Gateway Instance"
  default     = "GFW Data API Gateway"
}

variable "api_gateway_stage_name" {
  type        = string
  description = "Deployment stage name of API Gateway instance"
  default     = "deploy"
}

variable "api_gateway_url" {
  type        = string
  description = "The invoke url of the API Gateway stage"
  default     = ""
}

variable "data_lake_writer_instance_types" {
  type        = list(string)
  description = "memory optimized EC2 instances with local NVMe SSDs for data lake writer batche queues"
  default = [
    "r6id.large", "r6id.xlarge", "r6id.2xlarge", "r6id.4xlarge", "r6id.8xlarge", "r6id.12xlarge", "r6id.16xlarge", "r6id.24xlarge",
    "r5ad.large", "r5ad.xlarge", "r5ad.2xlarge", "r5ad.4xlarge", "r5ad.8xlarge", "r5ad.12xlarge", "r5ad.16xlarge", "r5ad.24xlarge",
    "r5d.large", "r5d.xlarge", "r5d.2xlarge", "r5d.4xlarge", "r5d.8xlarge", "r5d.12xlarge", "r5d.16xlarge", "r5d.24xlarge"
  ]
}

variable "general_nvme_instance_types" {
  type        = list(string)
  description = "Graviton (arm64) instances with local NVMe SSDs for the general_nvme compute environment, which runs pixETL and raster tile cache jobs. Smaller sizes serve jobs scaled down by zoom level."
  default = [
    "m8gd.large", "m8gd.xlarge", "m8gd.2xlarge", "m8gd.4xlarge", "m8gd.8xlarge", "m8gd.12xlarge", "m8gd.16xlarge", "m8gd.24xlarge",
    "m9gd.large", "m9gd.xlarge", "m9gd.2xlarge", "m9gd.4xlarge", "m9gd.8xlarge", "m9gd.12xlarge", "m9gd.16xlarge", "m9gd.24xlarge"
  ]
}

variable "general_nvme_max_vcpus" {
  type        = number
  description = "Maximum vCPUs for the general_nvme compute environment, on top of data_lake_max_vcpus within the account's On-Demand vCPU quota."
  default     = 576
}

variable "cogify_ami_id" {
  type        = string
  description = "ECS-optimized Amazon Linux 2023 arm64 AMI (us-east-1) for the batch_cogify compute environment. Changing it terminates running COG and resample jobs, so deploy that when there are none. For the newest one: aws ssm get-parameter --region us-east-1 --name /aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id --query Parameter.Value --output text"
  default     = "ami-02d146481e12d23e8"
}

variable "cogify_instance_types" {
  type        = list(string)
  description = "Graviton (arm64) memory optimized instances with local NVMe SSDs for the batch_cogify compute environment. Small sizes serve NDJSON exports. COG jobs (GDALCOGJob: 16 vCPUs, 115000 MiB) need at least a 4xlarge. The biggest resample jobs (ResampleJob: 96 vCPUs, 700000 MiB) need a 24xlarge."
  default = [
    "r9gd.large", "r9gd.xlarge", "r9gd.2xlarge", "r9gd.4xlarge", "r9gd.8xlarge", "r9gd.12xlarge", "r9gd.16xlarge", "r9gd.24xlarge",
    "r8gd.large", "r8gd.xlarge", "r8gd.2xlarge", "r8gd.4xlarge", "r8gd.8xlarge", "r8gd.12xlarge", "r8gd.16xlarge", "r8gd.24xlarge",
    "r7gd.large", "r7gd.xlarge", "r7gd.2xlarge", "r7gd.4xlarge", "r7gd.8xlarge", "r7gd.12xlarge", "r7gd.16xlarge"
  ]
}

variable "pixetl_job_memory" {
  type        = number
  description = "Memory (MiB) requested by pixETL jobs (PIXETL_JOB_MEMORY). With pixetl_job_vcpus it picks the general_nvme instance size: 180000 with 48 vCPUs fits an m8gd.12xlarge, 350000 with 96 an m8gd.24xlarge. It must fit the ECS-registered memory of a general_nvme instance type, or pixETL jobs wait in RUNNABLE."
  default     = 350000
}

variable "pixetl_job_vcpus" {
  type        = number
  description = "vCPUs requested by pixETL jobs (PIXETL_JOB_VCPUS); see pixetl_job_memory. On Graviton pixETL starts one worker per vCPU."
  default     = 96
}

variable "api_gateway_usage_plans" {
  type        = map(any)
  description = "Throttling limits for API Gateway"
  default = {
    internal_apps = {
      quota_limit = 5000000 # per day
      burst_limit = 1000
      rate_limit  = 200 # per second
    }
    external_apps = {
      quota_limit = 10000
      burst_limit = 20
      rate_limit  = 10
    }
  }
}

variable "force_delete_ecr_repos" {
  type = bool
  description = "Whether or not to delete non-empty ECR repos"
  default = false
}
