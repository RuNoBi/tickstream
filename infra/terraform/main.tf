# GCP infrastructure for tickstream.
#   terraform init && terraform apply -var project_id=<your-project>
#
# Runs on the BigQuery sandbox (no billing account) by default: datasets and
# service accounts only. Set enable_lake_bucket = true on a billed project to
# add the GCS data lake. Datasets the loader already created can be adopted with
#   terraform import 'google_bigquery_dataset.layer["tickstream_raw"]' projects/<p>/datasets/tickstream_raw
terraform {
  required_version = ">= 1.6"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.0" }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  bucket = "${var.project_id}-tickstream-lake"
  dataset_description = {
    tickstream_raw     = "Raw landing tables, sharded by month (klines) and day (trades)."
    tickstream_staging = null
    tickstream_marts   = null
  }
}

resource "google_project_service" "apis" {
  for_each           = toset(concat(["bigquery.googleapis.com", "iam.googleapis.com"], var.enable_lake_bucket ? ["storage.googleapis.com"] : []))
  service            = each.value
  disable_on_destroy = false
}

# ── Data lake (bronze Parquet) ───────────────────────────────────
resource "google_storage_bucket" "lake" {
  count                       = var.enable_lake_bucket ? 1 : 0
  name                        = local.bucket
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  # Raw trade micro-batches are compacted into BigQuery; keep 30 days in the lake.
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["bronze/trades/"]
    }
    action { type = "Delete" }
  }
  depends_on = [google_project_service.apis]
}

# ── Warehouse layers ─────────────────────────────────────────────
resource "google_bigquery_dataset" "layer" {
  for_each   = toset(["tickstream_raw", "tickstream_staging", "tickstream_marts"])
  dataset_id = each.value
  location   = var.region
  # The sandbox forces a 60-day table expiry; declared so plans don't drift.
  default_table_expiration_ms     = var.table_expiration_days == null ? null : var.table_expiration_days * 86400000
  default_partition_expiration_ms = var.table_expiration_days == null ? null : var.table_expiration_days * 86400000
  description                     = local.dataset_description[each.value]
  depends_on                      = [google_project_service.apis]
}

# ── Pipeline identity (least privilege) ──────────────────────────
resource "google_service_account" "pipeline" {
  account_id   = "tickstream-pipeline"
  display_name = "tickstream pipeline (ingestion, dbt)"
}

resource "google_storage_bucket_iam_member" "pipeline_lake" {
  count  = var.enable_lake_bucket ? 1 : 0
  bucket = google_storage_bucket.lake[0].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  for_each   = google_bigquery_dataset.layer
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "pipeline_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

# Read-only identity for the public dashboard.
resource "google_service_account" "dashboard" {
  account_id   = "tickstream-dashboard"
  display_name = "tickstream dashboard (read marts only)"
}

resource "google_bigquery_dataset_iam_member" "dashboard_marts" {
  dataset_id = google_bigquery_dataset.layer["tickstream_marts"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.dashboard.email}"
}

resource "google_project_iam_member" "dashboard_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dashboard.email}"
}
