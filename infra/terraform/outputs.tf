output "lake_bucket" { value = var.enable_lake_bucket ? "gs://${google_storage_bucket.lake[0].name}" : null }
output "pipeline_service_account" { value = google_service_account.pipeline.email }
output "dashboard_service_account" { value = google_service_account.dashboard.email }
