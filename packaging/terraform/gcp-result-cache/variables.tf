variable "project_id" {
  description = "Existing project that holds the result-cache bucket, such as an overflow project's project_id output."
  type        = string
}

variable "location" {
  description = "Location of the bucket; use the overflow jobs' region so reading the cache crosses no region."
  type        = string
  default     = "us-central1"
}

variable "retention_days" {
  description = "Days after which an object in the bucket is deleted. A job that misses the cache computes the result again."
  type        = number
  default     = 30

  validation {
    condition     = var.retention_days >= 1
    error_message = "retention_days must be at least 1."
  }
}

variable "runners" {
  description = "The job service accounts whose jobs read and add to the cache: the runner_service_account outputs of overflow projects, each under a label of the operator's choosing, such as the module instance's name. The labels key the grants, so a runner of a project created in the same apply can be listed."
  type        = map(string)
  default     = {}

  validation {
    condition = alltrue([
      for email in values(var.runners) :
      can(regex("^[a-z][a-z0-9-]*@[a-z][a-z0-9-]*\\.iam\\.gserviceaccount\\.com$", email))
    ])
    error_message = "runners must map labels to service account emails, such as agcoord-overflow-runner@PROJECT_ID.iam.gserviceaccount.com."
  }
}

variable "exempt_key_creation_org_policy" {
  description = "Exempt the bucket's project from an organization-wide iam.disableServiceAccountKeyCreation policy so create-result-cache-key can mint a workstation key."
  type        = bool
  default     = false
}
