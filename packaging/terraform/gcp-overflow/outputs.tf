output "project_id" {
  description = "Project that runs overflow jobs."
  value       = google_project.overflow.project_id
}

output "region" {
  description = "Region of the image repository and of the overflow jobs."
  value       = var.region
}

output "registry" {
  description = "Image path prefix of the repository; executors push PREFIX/toolchain and PREFIX/run."
  value       = "${var.region}-docker.pkg.dev/${google_project.overflow.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "job_image_package" {
  description = "Package name executors must push job images under, which the cleanup policy matches."
  value       = local.job_image_package
}

output "toolchain_image_package" {
  description = "Package name executors must push toolchain images under, which the cleanup policy matches."
  value       = local.toolchain_image_package
}

output "runner_service_account" {
  description = "Email of the service account job machines run as."
  value       = google_service_account.runner.email
}

output "result_cache_url" {
  description = "URL of the private result-cache bucket that the runner and the result-cache client may read and add to."
  value       = "gs://${google_storage_bucket.result_cache.name}"
}

output "result_cache_client_email" {
  description = "Email of the service account whose key a workstation uses to read and add to the result cache."
  value       = google_service_account.result_cache_client.email
}

output "granted_cpu_quota" {
  description = "CPUs Google grants under both requested CPU quotas, the lower of the two, as of the last apply or refresh; null when cpu_quota is null. An overflow pool's capacities.cpu must not exceed it."
  value = var.cpu_quota == null ? null : min(
    tonumber(one(google_cloud_quotas_quota_preference.cpus_all_regions[0].quota_config).granted_value),
    tonumber(one(google_cloud_quotas_quota_preference.cpus_region[0].quota_config).granted_value),
  )
}
