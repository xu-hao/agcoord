variable "project_id" {
  description = "Globally unique, permanent ID of the project that runs overflow jobs."
  type        = string
}

variable "project_name" {
  description = "Display name of the project."
  type        = string
  default     = "AGCoord overflow"
}

variable "billing_account" {
  description = "Billing account ID to attach, as XXXXXX-XXXXXX-XXXXXX. Keep it in an uncommitted variable file."
  type        = string
}

variable "org_id" {
  description = "Organization that owns the project, or null for a project without one."
  type        = string
  default     = null
}

variable "folder_id" {
  description = "Folder that holds the project, or null. Set at most one of org_id and folder_id."
  type        = string
  default     = null
}

variable "region" {
  description = "Region of the image repository and of the overflow jobs."
  type        = string
  default     = "us-central1"
}

variable "repository_id" {
  description = "Name of the Artifact Registry Docker repository that holds toolchain and job images."
  type        = string
  default     = "agcoord-overflow"
}

variable "job_image_retention_days" {
  description = "Days after which a job image the executor failed to delete is removed."
  type        = number
  default     = 2

  validation {
    condition     = var.job_image_retention_days >= 1
    error_message = "job_image_retention_days must be at least 1."
  }
}

variable "toolchain_image_retention_days" {
  description = "Days after which a toolchain image is removed. An executor pushes it again when it is next needed."
  type        = number
  default     = 30

  validation {
    condition     = var.toolchain_image_retention_days >= 1
    error_message = "toolchain_image_retention_days must be at least 1."
  }
}

variable "result_cache_retention_days" {
  description = "Days after which an object in the result-cache bucket is deleted. A job that misses the cache computes the result again."
  type        = number
  default     = 30

  validation {
    condition     = var.result_cache_retention_days >= 1
    error_message = "result_cache_retention_days must be at least 1."
  }
}

variable "submitters" {
  description = "IAM members, such as user:alice@example.com, allowed to run overflow jobs without being project owners."
  type        = set(string)
  default     = []
}

variable "exempt_key_creation_org_policy" {
  description = "Exempt this project from an organization-wide iam.disableServiceAccountKeyCreation policy so create-result-cache-key can mint a workstation key."
  type        = bool
  default     = false
}

variable "cpu_quota" {
  description = "Logical CPUs to request for both Compute Engine CPU quotas that bound how many job machines run at once: the project-wide quota across all regions and the quota in region. Null leaves both quotas as Google set them. Size the pool's capacities.cpu from the granted_cpu_quota output, not from this request."
  type        = number
  default     = null

  validation {
    condition     = var.cpu_quota == null ? true : var.cpu_quota >= 1 && floor(var.cpu_quota) == var.cpu_quota
    error_message = "cpu_quota must be a whole number of CPUs, at least 1, or null."
  }
}

variable "quota_contact_email" {
  description = "Email address Google may contact about the cpu_quota request; its account must be allowed to update the project's quotas. Required when cpu_quota is set. Keep it in an uncommitted variable file."
  type        = string
  default     = null
}

variable "shared_result_cache_runners" {
  description = "Emails of the job service accounts of other overflow projects, their runner_service_account outputs, whose jobs use this project's result cache. Each may read and add to it exactly as this project's own job service account may."
  type        = set(string)
  default     = []

  validation {
    condition = alltrue([
      for email in var.shared_result_cache_runners :
      can(regex("^[a-z][a-z0-9-]*@[a-z][a-z0-9-]*\\.iam\\.gserviceaccount\\.com$", email))
    ])
    error_message = "shared_result_cache_runners must hold service account emails, such as agcoord-overflow-runner@PROJECT_ID.iam.gserviceaccount.com."
  }
}
