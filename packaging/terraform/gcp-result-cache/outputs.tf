output "result_cache_url" {
  description = "URL of the private result-cache bucket that the listed runners and the result-cache client may read and add to."
  value       = "gs://${google_storage_bucket.result_cache.name}"
}

output "result_cache_client_email" {
  description = "Email of the service account whose key a workstation uses to read and add to the result cache."
  value       = google_service_account.result_cache_client.email
}
