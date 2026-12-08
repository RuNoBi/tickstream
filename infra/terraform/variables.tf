variable "project_id" {
  type        = string
  description = "GCP project id"
}

variable "region" {
  type        = string
  default     = "asia-southeast1" # Singapore: closest BigQuery region to Bangkok
  description = "Region for the bucket and datasets"
}

variable "enable_lake_bucket" {
  type        = bool
  default     = false
  description = "Create the GCS lake bucket. Needs billing; the BigQuery sandbox has no Cloud Storage."
}

variable "table_expiration_days" {
  type        = number
  default     = 60
  description = "Default table expiry. The BigQuery sandbox enforces 60; set null on a billed project."
}
