# The identity an executor acts as, so a pool keeps running when a person's Google login
# lapses.  The account holds no role here; each overflow project whose jobs it runs grants it
# what an executor needs by listing its email in that project's executors.  Nothing here runs
# or bills by itself.

locals {
  services = toset(concat(
    ["iam.googleapis.com"],
    var.exempt_key_creation_org_policy ? ["orgpolicy.googleapis.com"] : [],
  ))
}

resource "google_project_service" "enabled" {
  for_each = local.services

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# Its key is created outside Terraform, so no private key enters Terraform state.
resource "google_service_account" "executor" {
  project      = var.project_id
  account_id   = var.account_id
  display_name = "AGCoord overflow executor"

  depends_on = [google_project_service.enabled]
}

# An organization that enforces iam.disableServiceAccountKeyCreation blocks
# create-executor-key unless this project overrides the constraint.  Only one configuration
# may manage the override of a project, so leave this off when another module, such as a
# result cache in the same project, already sets it.
resource "google_org_policy_policy" "allow_executor_key_creation" {
  count = var.exempt_key_creation_org_policy ? 1 : 0

  name   = "projects/${var.project_id}/policies/iam.disableServiceAccountKeyCreation"
  parent = "projects/${var.project_id}"

  spec {
    rules {
      enforce = "FALSE"
    }
  }

  depends_on = [google_project_service.enabled]
}
