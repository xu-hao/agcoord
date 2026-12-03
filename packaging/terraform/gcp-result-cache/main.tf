# A result cache that AGCoord jobs and workstations share: a private bucket in an existing
# project, so a check's cache survives the job machine that produced it.  Every overflow
# project whose jobs use the cache lists its job service account in runners, so a check
# reuses the same results wherever it runs.  Nothing here runs by itself; stored entries
# cost by size.

locals {
  services = toset(concat(
    ["iam.googleapis.com", "storage.googleapis.com"],
    var.exempt_key_creation_org_policy ? ["orgpolicy.googleapis.com"] : [],
  ))

  # A result cache reads, lists, and adds entries; it never replaces or deletes one.  Object
  # viewer and object creator allow exactly that: overwriting an object needs the delete
  # permission, which neither grants.
  roles = toset([
    "roles/storage.objectViewer",
    "roles/storage.objectCreator",
  ])
}

resource "google_project_service" "enabled" {
  for_each = local.services

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# Anyone who can add to the bucket can make a later job reuse a result it never computed, so
# only the listed runners and the result-cache client may add to it, and none may replace or
# delete an entry.  Deleting entries is left to project owners, through their project role.
resource "google_storage_bucket" "result_cache" {
  project                     = var.project_id
  name                        = "${var.project_id}-result-cache"
  location                    = var.location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  lifecycle_rule {
    condition {
      age = var.retention_days
    }

    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

# Job machines of every listed overflow project, each run by its project's job service
# account, read and add to the cache.  They get these two roles and nothing else.  The grants
# are keyed by the runners' labels, not their emails: a project created in the same apply has
# no email until then, and Terraform must know every key when it plans.
resource "google_storage_bucket_iam_member" "runner_result_cache_access" {
  for_each = {
    for pair in setproduct(keys(var.runners), local.roles) :
    "${pair[0]} ${pair[1]}" => { email = var.runners[pair[0]], role = pair[1] }
  }

  bucket = google_storage_bucket.result_cache.name
  role   = each.value.role
  member = "serviceAccount:${each.value.email}"
}

# The identity a workstation uses for the result cache.  It holds no project role and no
# grant beyond this bucket, so code that reads its key can do no more than a job can do to the
# cache.  Its key is created outside Terraform, so no private key enters Terraform state.
resource "google_service_account" "result_cache_client" {
  project      = var.project_id
  account_id   = "agcoord-result-cache-client"
  display_name = "AGCoord result-cache client"

  depends_on = [google_project_service.enabled]
}

resource "google_storage_bucket_iam_member" "client_result_cache_access" {
  for_each = local.roles

  bucket = google_storage_bucket.result_cache.name
  role   = each.value
  member = google_service_account.result_cache_client.member
}

# An organization that enforces iam.disableServiceAccountKeyCreation blocks
# create-result-cache-key unless this project overrides the constraint.  Keeping the
# exemption off by default avoids enabling the Organization Policy API or requiring
# roles/orgpolicy.policyAdmin when the project has no organization policy to override.
resource "google_org_policy_policy" "allow_result_cache_key_creation" {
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
