output "lake_bucket" { value = "gs://${google_storage_bucket.lake.name}" }
output "pipeline_service_account" { value = google_service_account.pipeline.email }
output "dashboard_service_account" { value = google_service_account.dashboard.email }
