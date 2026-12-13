variable "project" { type = string }
variable "name_suffix" { type = string }
variable "aurora_compute_environment_arn" { type = string }
variable "data_lake_compute_environment_arn" { type = string }
variable "cogify_compute_environment_arn" { type = string }
variable "tile_cache_compute_environment_arn" { type = string }
variable "pixetl_compute_environment_arn" { type = string }
variable "pixetl_fallback_compute_environment_arn" {
  type        = string
  default     = ""
  description = "Optional second compute environment for the pixETL queue, used when the first can't take a job"
}
variable "gdal_repository_url" { type = string }
variable "postgres_repository_url" { type = string }
variable "pixetl_repository_url" { type = string }
variable "tile_cache_repository_url" { type = string }
variable "environment" { type = string }
variable "iam_policy_arn" { type = list(string) }
variable "aurora_max_vcpus" { type = number }
variable "gcs_secret" { type = string }
