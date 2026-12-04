output "email" {
  description = "Email of the executor service account: list it in each overflow project's executors and name it with --account in each pool's executor."
  value       = google_service_account.executor.email
}
