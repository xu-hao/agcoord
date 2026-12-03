"""Static and mock-provider checks of the Terraform module that provisions a shared result cache.

The checks are opt-in and never contact a cloud API; ``terraform_modules`` explains why.
"""

from __future__ import annotations

from pathlib import Path
import re

from terraform_modules import (
    MODULES,
    initialised_copy,
    module_files,
    needs_terraform,
    run_terraform_test,
    terraform,
)


MODULE = "gcp-result-cache"


@needs_terraform
def test_the_module_is_canonically_formatted():
    completed = terraform("fmt", "-check", "-diff", "-recursive", cwd=MODULES / MODULE)

    assert completed.returncode == 0, completed.stdout + completed.stderr


@needs_terraform
def test_the_module_is_valid_against_the_provider_schema(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    validated = terraform("validate", "-no-color", cwd=module)

    assert validated.returncode == 0, validated.stdout + validated.stderr


# Run against a mock provider, so nothing is created and no credentials are needed.  The
# client account's identity is fixed, because the IAM grants that use it are validated.
RESULT_CACHE_TEST = """
mock_provider "google" {
  override_resource {
    target = google_service_account.result_cache_client
    values = {
      name   = "projects/cache-example/serviceAccounts/agcoord-result-cache-client@cache-example.iam.gserviceaccount.com"
      email  = "agcoord-result-cache-client@cache-example.iam.gserviceaccount.com"
      member = "serviceAccount:agcoord-result-cache-client@cache-example.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "cache-example"
  location   = "europe-west4"
  runners = {
    one = "agcoord-overflow-runner@overflow-one.iam.gserviceaccount.com"
    two = "agcoord-overflow-runner@overflow-two.iam.gserviceaccount.com"
  }
}

run "result_cache_is_private_and_expires" {
  command = apply

  assert {
    condition     = output.result_cache_url == "gs://cache-example-result-cache"
    error_message = "result_cache_url does not name the project's result-cache bucket"
  }

  assert {
    condition = (
      google_storage_bucket.result_cache.project == "cache-example" && (
        google_storage_bucket.result_cache.location == "EUROPE-WEST4" ||
        google_storage_bucket.result_cache.location == "europe-west4"
      )
    )
    error_message = "the result cache is not in the given project and location"
  }

  assert {
    condition     = google_storage_bucket.result_cache.uniform_bucket_level_access
    error_message = "the result cache allows per-object ACLs"
  }

  assert {
    condition     = google_storage_bucket.result_cache.public_access_prevention == "enforced"
    error_message = "the result cache can be made public"
  }

  assert {
    condition = (
      one(one(google_storage_bucket.result_cache.lifecycle_rule).action).type == "Delete" &&
      one(one(google_storage_bucket.result_cache.lifecycle_rule).condition).age == 30
    )
    error_message = "result-cache objects are not deleted after the default 30 days"
  }

  assert {
    condition     = google_project_service.enabled["storage.googleapis.com"].project == "cache-example"
    error_message = "the Cloud Storage API is not enabled in the cache's project"
  }

  assert {
    condition = (
      toset([
        for grant in google_storage_bucket_iam_member.runner_result_cache_access :
        "${grant.member} ${grant.role}"
      ]) ==
      toset([
        "serviceAccount:agcoord-overflow-runner@overflow-one.iam.gserviceaccount.com roles/storage.objectViewer",
        "serviceAccount:agcoord-overflow-runner@overflow-one.iam.gserviceaccount.com roles/storage.objectCreator",
        "serviceAccount:agcoord-overflow-runner@overflow-two.iam.gserviceaccount.com roles/storage.objectViewer",
        "serviceAccount:agcoord-overflow-runner@overflow-two.iam.gserviceaccount.com roles/storage.objectCreator",
      ]) &&
      alltrue([
        for grant in google_storage_bucket_iam_member.runner_result_cache_access :
        grant.bucket == google_storage_bucket.result_cache.name
      ]) &&
      toset(keys(google_storage_bucket_iam_member.runner_result_cache_access)) ==
      toset([
        "one roles/storage.objectViewer",
        "one roles/storage.objectCreator",
        "two roles/storage.objectViewer",
        "two roles/storage.objectCreator",
      ])
    )
    error_message = "each runner's result-cache roles are not exactly object viewer and object creator"
  }

  assert {
    condition = (
      google_service_account.result_cache_client.project == "cache-example" &&
      google_service_account.result_cache_client.account_id == "agcoord-result-cache-client"
    )
    error_message = "the result-cache client account is not in the cache's project"
  }

  assert {
    condition     = output.result_cache_client_email == "agcoord-result-cache-client@cache-example.iam.gserviceaccount.com"
    error_message = "result_cache_client_email does not name the result-cache client account"
  }

  assert {
    condition = (
      toset([for grant in google_storage_bucket_iam_member.client_result_cache_access : grant.role]) ==
      toset(["roles/storage.objectViewer", "roles/storage.objectCreator"]) &&
      alltrue([
        for grant in google_storage_bucket_iam_member.client_result_cache_access :
        grant.bucket == google_storage_bucket.result_cache.name &&
        grant.member == "serviceAccount:agcoord-result-cache-client@cache-example.iam.gserviceaccount.com"
      ])
    )
    error_message = "the client's result-cache roles are not exactly object viewer and object creator"
  }

  assert {
    condition = (
      !contains(keys(google_project_service.enabled), "orgpolicy.googleapis.com") &&
      length(google_org_policy_policy.allow_result_cache_key_creation) == 0
    )
    error_message = "the organization-policy exemption is enabled by default"
  }
}

run "a_cache_without_runners_grants_no_job_machine" {
  command = plan

  variables {
    runners = {}
  }

  assert {
    condition     = length(google_storage_bucket_iam_member.runner_result_cache_access) == 0
    error_message = "a job machine is granted the cache although no runner is listed"
  }
}

run "runners_are_service_accounts" {
  command = plan

  variables {
    runners = { alice = "user:alice@example.com" }
  }

  expect_failures = [var.runners]
}

run "key_creation_org_policy_exemption_is_project_scoped" {
  command = apply

  variables {
    exempt_key_creation_org_policy = true
  }

  assert {
    condition     = google_project_service.enabled["orgpolicy.googleapis.com"].service == "orgpolicy.googleapis.com"
    error_message = "the Organization Policy API is not enabled when the exemption is requested"
  }

  assert {
    condition     = google_org_policy_policy.allow_result_cache_key_creation[0].name == "projects/cache-example/policies/iam.disableServiceAccountKeyCreation"
    error_message = "the key-creation policy override does not target iam.disableServiceAccountKeyCreation on the cache's project"
  }

  assert {
    condition     = one(one(google_org_policy_policy.allow_result_cache_key_creation[0].spec).rules).enforce == "FALSE"
    error_message = "the key-creation policy override does not disable enforcement on the cache's project"
  }
}

run "retention_is_configurable" {
  command = apply

  variables {
    retention_days = 7
  }

  assert {
    condition     = one(one(google_storage_bucket.result_cache.lifecycle_rule).condition).age == 7
    error_message = "retention_days does not set the result cache's retention"
  }
}

run "retention_must_be_positive" {
  command = plan

  variables {
    retention_days = 0
  }

  expect_failures = [var.retention_days]
}
"""


# Every grant on the bucket the module declares.  An object admin could replace or delete
# cached results, so the bucket is granted only to the listed runners and the client account,
# each as object viewer and object creator; project owners reach it through their project role.
RESULT_CACHE_GRANTS = {
    "google_storage_bucket_iam_member.client_result_cache_access",
    "google_storage_bucket_iam_member.runner_result_cache_access",
}

# Every resource that refers to the client account.  Its key may sit on a workstation that
# runs untrusted code, so its only grants are on the result-cache bucket.
CLIENT_ACCOUNT_USERS = {"google_storage_bucket_iam_member.client_result_cache_access"}


@needs_terraform
def test_the_result_cache_is_private_and_only_readable_and_appendable(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    run_terraform_test(module, "result_cache", RESULT_CACHE_TEST)

    # The graph lists every resource the module declares without contacting the provider.
    graph = terraform("graph", cwd=module)
    assert graph.returncode == 0, graph.stdout + graph.stderr
    bucket_grants = set(re.findall(r'"(google_storage_bucket_iam_[a-z_]+\.[a-z_]+)"', graph.stdout))
    assert bucket_grants == RESULT_CACHE_GRANTS
    client_account_users = set(
        re.findall(r'"([a-z_]+\.[a-z_]+)" -> "google_service_account\.result_cache_client"', graph.stdout)
    )
    assert client_account_users == CLIENT_ACCOUNT_USERS


def test_the_module_carries_no_operator_values_or_state():
    # The source distribution ships everything below packaging/, so a state or variable
    # file left in the module would publish an operator's project.
    assert module_files(MODULE) == {"main.tf", "outputs.tf", "variables.tf", "versions.tf"}


# The operator root the coordinator guide shows for several projects: two overflow projects,
# neither existing yet, whose job service accounts share one cache.  Their emails are known only
# after apply, so the plan proves the cache's grants do not need them to be known earlier.
SEVERAL_PROJECTS_ROOT = """
provider "google" {}

provider "google" {
  alias = "second"
}

module "overflow" {
  source = "MODULES/gcp-overflow"

  project_id      = "overflow-one"
  billing_account = "000000-000000-000000"
}

module "overflow_second" {
  source    = "MODULES/gcp-overflow"
  providers = { google = google.second }

  project_id      = "overflow-two"
  billing_account = "111111-111111-111111"
}

module "result_cache" {
  source = "MODULES/gcp-result-cache"

  project_id = module.overflow.project_id
  runners = {
    overflow        = module.overflow.runner_service_account
    overflow_second = module.overflow_second.runner_service_account
  }
}
"""

SEVERAL_PROJECTS_TEST = """
mock_provider "google" {}

mock_provider "google" {
  alias = "second"
}

# The plan fails outright if a grant's key is unknown until apply.
run "new_projects_share_one_cache" {
  command = plan

  assert {
    condition     = module.result_cache.result_cache_url == "gs://overflow-one-result-cache"
    error_message = "the shared cache is not in the first overflow project"
  }
}
"""


@needs_terraform
def test_new_overflow_projects_can_share_one_cache_in_a_single_plan(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "main.tf").write_text(SEVERAL_PROJECTS_ROOT.replace("MODULES", str(MODULES)))
    initialised = terraform("init", "-backend=false", "-input=false", "-no-color", cwd=root)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr

    run_terraform_test(root, "several_projects", SEVERAL_PROJECTS_TEST)
