variable "project_id" {
  description = "Existing project that holds the executor service account, such as an overflow project's project_id output. The account can run jobs in any overflow project that lists it."
  type        = string
}

variable "account_id" {
  description = "Account ID of the executor service account; its email is ACCOUNT_ID@PROJECT_ID.iam.gserviceaccount.com."
  type        = string
  default     = "agcoord-overflow-executor"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.account_id))
    error_message = "account_id must be 6 to 30 lowercase letters, digits, or hyphens, starting with a letter and not ending with a hyphen."
  }
}

variable "exempt_key_creation_org_policy" {
  description = "Exempt the account's project from an organization-wide iam.disableServiceAccountKeyCreation policy so create-executor-key can mint the executor's key. Leave false when another module already exempts the project."
  type        = bool
  default     = false
}
