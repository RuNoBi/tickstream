variable "project_id" {
  type        = string
  description = "GCP project id"
}

variable "region" {
  type        = string
  default     = "asia-southeast1" # Singapore: closest BigQuery region to Bangkok
  description = "Region for the bucket and datasets"
}
