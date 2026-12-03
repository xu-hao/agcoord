"""Static checks of the Terraform module that provisions a GCP overflow project.

The formatting, schema, and mock-provider checks need the ``terraform`` executable
(1.7 or later for ``terraform test`` mocks) and a provider download, so they are opt-in:
set ``AGCOORD_TEST_TERRAFORM=1``.  They never contact a
cloud API and never read credentials.  Applying the module to a real project is an
operator action, not a test.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import subprocess

import pytest


MODULE = Path(__file__).resolve().parents[1] / "packaging" / "terraform" / "gcp-overflow"

needs_terraform = pytest.mark.skipif(
    os.environ.get("AGCOORD_TEST_TERRAFORM") != "1",
    reason="set AGCOORD_TEST_TERRAFORM=1 to check the Terraform module",
)


def _terraform(*arguments: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    executable = shutil.which("terraform")
    assert executable is not None, "AGCOORD_TEST_TERRAFORM=1 requires terraform on PATH"
    environment = {
        name: value
        for name, value in os.environ.items()
        # Validation must not depend on, or be able to use, anyone's cloud credentials.
        if not name.startswith(("GOOGLE_", "CLOUDSDK_", "TF_VAR_"))
    }
    environment["TF_IN_AUTOMATION"] = "1"
    return subprocess.run(
        [executable, *arguments],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        timeout=600,
    )


@needs_terraform
def test_the_module_is_canonically_formatted():
    completed = _terraform("fmt", "-check", "-diff", "-recursive", cwd=MODULE)

    assert completed.returncode == 0, completed.stdout + completed.stderr


@needs_terraform
def test_the_module_is_valid_against_the_provider_schema(tmp_path: Path):
    # Work on a copy so the provider download never lands in the repository.
    module = tmp_path / "gcp-overflow"
    shutil.copytree(MODULE, module, ignore=shutil.ignore_patterns(".terraform*"))

    initialised = _terraform("init", "-backend=false", "-input=false", "-no-color", cwd=module)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr

    validated = _terraform("validate", "-no-color", cwd=module)
    assert validated.returncode == 0, validated.stdout + validated.stderr


# Run against a mock provider, so nothing is created and no credentials are needed.  The
# service accounts' identities are fixed, because the IAM grants that use them are validated.
MOCK_GOOGLE_PROVIDER = """
mock_provider "google" {
  override_resource {
    target = google_service_account.runner
    values = {
      name   = "projects/overflow-example/serviceAccounts/agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
      member = "serviceAccount:agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
    }
  }

  override_resource {
    target = google_service_account.result_cache_client
    values = {
      name   = "projects/overflow-example/serviceAccounts/agcoord-result-cache-client@overflow-example.iam.gserviceaccount.com"
      email  = "agcoord-result-cache-client@overflow-example.iam.gserviceaccount.com"
      member = "serviceAccount:agcoord-result-cache-client@overflow-example.iam.gserviceaccount.com"
    }
  }
}
"""

RESULT_CACHE_TEST = MOCK_GOOGLE_PROVIDER + """

variables {
  project_id      = "overflow-example"
  billing_account = "000000-000000-000000"
  region          = "europe-west4"
  submitters      = ["user:alice@example.com", "group:builders@example.com"]
}

run "result_cache_is_private_and_expires" {
  command = apply

  assert {
    condition     = output.result_cache_url == "gs://overflow-example-result-cache"
    error_message = "result_cache_url does not name the project's result-cache bucket"
  }

  assert {
    condition = (
      google_storage_bucket.result_cache.location == "EUROPE-WEST4" ||
      google_storage_bucket.result_cache.location == "europe-west4"
    )
    error_message = "the result cache is not in the module's region"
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
    condition     = google_project_service.enabled["storage.googleapis.com"].service == "storage.googleapis.com"
    error_message = "the Cloud Storage API is not enabled"
  }

  assert {
    condition = (
      toset([for grant in google_storage_bucket_iam_member.runner_result_cache_access : grant.role]) ==
      toset(["roles/storage.objectViewer", "roles/storage.objectCreator"]) &&
      alltrue([
        for grant in google_storage_bucket_iam_member.runner_result_cache_access :
        grant.bucket == google_storage_bucket.result_cache.name &&
        grant.member == "serviceAccount:agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
      ])
    )
    error_message = "the runner's result-cache roles are not exactly object viewer and object creator"
  }

  assert {
    condition = (
      google_service_account.result_cache_client.account_id == "agcoord-result-cache-client" &&
      length(google_service_account.result_cache_client.account_id) >= 6 &&
      length(google_service_account.result_cache_client.account_id) <= 30
    )
    error_message = "the result-cache client account ID is not a valid service account ID"
  }

  assert {
    condition     = output.result_cache_client_email == "agcoord-result-cache-client@overflow-example.iam.gserviceaccount.com"
    error_message = "result_cache_client_email does not name the result-cache client account"
  }

  assert {
    condition = (
      toset([for grant in google_storage_bucket_iam_member.client_result_cache_access : grant.role]) ==
      toset(["roles/storage.objectViewer", "roles/storage.objectCreator"]) &&
      alltrue([
        for grant in google_storage_bucket_iam_member.client_result_cache_access :
        grant.bucket == google_storage_bucket.result_cache.name &&
        grant.member == "serviceAccount:agcoord-result-cache-client@overflow-example.iam.gserviceaccount.com"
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

  assert {
    condition     = length(google_storage_bucket_iam_member.shared_runner_result_cache_access) == 0
    error_message = "the result cache is shared with another project by default"
  }
}

run "other_projects_job_machines_share_the_result_cache_as_runners" {
  command = apply

  variables {
    shared_result_cache_runners = ["agcoord-overflow-runner@overflow-other.iam.gserviceaccount.com"]
  }

  assert {
    condition = (
      toset([
        for grant in google_storage_bucket_iam_member.shared_runner_result_cache_access :
        "${grant.member} ${grant.role}"
      ]) ==
      toset([
        "serviceAccount:agcoord-overflow-runner@overflow-other.iam.gserviceaccount.com roles/storage.objectViewer",
        "serviceAccount:agcoord-overflow-runner@overflow-other.iam.gserviceaccount.com roles/storage.objectCreator",
      ]) &&
      alltrue([
        for grant in google_storage_bucket_iam_member.shared_runner_result_cache_access :
        grant.bucket == google_storage_bucket.result_cache.name
      ])
    )
    error_message = "another project's job service account does not get exactly the runner's result-cache roles"
  }
}

run "shared_result_cache_runners_are_service_accounts" {
  command = plan

  variables {
    shared_result_cache_runners = ["user:alice@example.com"]
  }

  expect_failures = [var.shared_result_cache_runners]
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
    condition     = length(google_org_policy_policy.allow_result_cache_key_creation) == 1
    error_message = "the project-scoped key-creation policy override was not declared"
  }

  assert {
    condition     = google_org_policy_policy.allow_result_cache_key_creation[0].parent == "projects/overflow-example"
    error_message = "the key-creation policy override is not scoped to the overflow project"
  }

  assert {
    condition     = google_org_policy_policy.allow_result_cache_key_creation[0].name == "projects/overflow-example/policies/iam.disableServiceAccountKeyCreation"
    error_message = "the key-creation policy override does not target iam.disableServiceAccountKeyCreation on the overflow project"
  }

  assert {
    condition     = one(one(google_org_policy_policy.allow_result_cache_key_creation[0].spec).rules).enforce == "FALSE"
    error_message = "the key-creation policy override does not disable enforcement on the overflow project"
  }
}

run "result_cache_retention_is_configurable" {
  command = apply

  variables {
    result_cache_retention_days = 7
  }

  assert {
    condition     = one(one(google_storage_bucket.result_cache.lifecycle_rule).condition).age == 7
    error_message = "result_cache_retention_days does not set the result cache's retention"
  }
}

run "result_cache_retention_must_be_positive" {
  command = plan

  variables {
    result_cache_retention_days = 0
  }

  expect_failures = [var.result_cache_retention_days]
}
"""


# Every grant on the result-cache bucket the module declares.  An object admin could replace
# or delete cached results, so the bucket is granted only to the runner, the client account,
# and the job service accounts of other overflow projects that share the cache, each as
# object viewer and object creator; submitters use the client account, and project owners
# reach the bucket through their project role.
RESULT_CACHE_GRANTS = {
    "google_storage_bucket_iam_member.client_result_cache_access",
    "google_storage_bucket_iam_member.runner_result_cache_access",
    "google_storage_bucket_iam_member.shared_runner_result_cache_access",
}

# Every resource that refers to the client account.  Its key may sit on a workstation that
# runs untrusted code, so its only grants are on the result-cache bucket.
CLIENT_ACCOUNT_USERS = {"google_storage_bucket_iam_member.client_result_cache_access"}


@needs_terraform
def test_the_result_cache_is_private_and_only_readable_and_appendable(tmp_path: Path):
    module = tmp_path / "gcp-overflow"
    shutil.copytree(MODULE, module, ignore=shutil.ignore_patterns(".terraform*"))
    (module / "tests").mkdir()
    (module / "tests" / "result_cache.tftest.hcl").write_text(RESULT_CACHE_TEST)

    initialised = _terraform("init", "-backend=false", "-input=false", "-no-color", cwd=module)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr

    tested = _terraform("test", "-no-color", cwd=module)
    assert tested.returncode == 0, tested.stdout + tested.stderr

    # The graph lists every resource the module declares without contacting the provider.
    graph = _terraform("graph", cwd=module)
    assert graph.returncode == 0, graph.stdout + graph.stderr
    bucket_grants = set(re.findall(r'"(google_storage_bucket_iam_[a-z_]+\.[a-z_]+)"', graph.stdout))
    assert bucket_grants == RESULT_CACHE_GRANTS
    client_account_users = set(
        re.findall(r'"([a-z_]+\.[a-z_]+)" -> "google_service_account\.result_cache_client"', graph.stdout)
    )
    assert client_account_users == CLIENT_ACCOUNT_USERS


# The CPU quota requests, planned and applied against a mock provider.  The mock stands in for
# Google's answer: it grants less across all regions than in the region, as a new project does.
CPU_QUOTA_TEST = MOCK_GOOGLE_PROVIDER + """

variables {
  project_id      = "overflow-example"
  billing_account = "000000-000000-000000"
  region          = "europe-west4"
}

run "cpu_quotas_are_left_alone_by_default" {
  command = plan

  assert {
    condition = (
      length(google_cloud_quotas_quota_preference.cpus_all_regions) == 0 &&
      length(google_cloud_quotas_quota_preference.cpus_region) == 0
    )
    error_message = "a CPU quota is requested although cpu_quota is null"
  }

  assert {
    condition     = !contains(keys(google_project_service.enabled), "cloudquotas.googleapis.com")
    error_message = "the Cloud Quotas API is enabled although cpu_quota is null"
  }

  assert {
    condition     = output.granted_cpu_quota == null
    error_message = "granted_cpu_quota is reported although cpu_quota is null"
  }
}

run "cpu_quota_requests_both_cpu_quotas" {
  command = apply

  variables {
    cpu_quota           = 64
    quota_contact_email = "alice@example.com"
  }

  override_resource {
    target = google_cloud_quotas_quota_preference.cpus_all_regions
    values = {
      quota_config = { granted_value = "12" }
    }
  }

  override_resource {
    target = google_cloud_quotas_quota_preference.cpus_region
    values = {
      quota_config = { granted_value = "64" }
    }
  }

  assert {
    condition     = google_project_service.enabled["cloudquotas.googleapis.com"].service == "cloudquotas.googleapis.com"
    error_message = "the Cloud Quotas API is not enabled"
  }

  assert {
    condition = (
      google_cloud_quotas_quota_preference.cpus_all_regions[0].parent == "projects/overflow-example" &&
      google_cloud_quotas_quota_preference.cpus_all_regions[0].service == "compute.googleapis.com" &&
      google_cloud_quotas_quota_preference.cpus_all_regions[0].quota_id == "CPUS-ALL-REGIONS-per-project" &&
      google_cloud_quotas_quota_preference.cpus_all_regions[0].contact_email == "alice@example.com"
    )
    error_message = "the project-wide CPU quota is not requested for the overflow project"
  }

  assert {
    condition = (
      google_cloud_quotas_quota_preference.cpus_region[0].parent == "projects/overflow-example" &&
      google_cloud_quotas_quota_preference.cpus_region[0].service == "compute.googleapis.com" &&
      google_cloud_quotas_quota_preference.cpus_region[0].quota_id == "CPUS-per-project-region" &&
      google_cloud_quotas_quota_preference.cpus_region[0].dimensions == tomap({ region = "europe-west4" }) &&
      google_cloud_quotas_quota_preference.cpus_region[0].contact_email == "alice@example.com"
    )
    error_message = "the CPU quota of the module's region is not requested"
  }

  assert {
    condition     = output.granted_cpu_quota == 12
    error_message = "granted_cpu_quota is not the lower of the two granted quotas"
  }
}

run "cpu_quota_requests_carry_the_preferred_value" {
  command = plan

  variables {
    cpu_quota           = 64
    quota_contact_email = "alice@example.com"
  }

  assert {
    condition = (
      one(google_cloud_quotas_quota_preference.cpus_all_regions[0].quota_config).preferred_value == "64" &&
      one(google_cloud_quotas_quota_preference.cpus_region[0].quota_config).preferred_value == "64"
    )
    error_message = "a CPU quota request does not prefer cpu_quota"
  }
}

run "cpu_quota_needs_a_contact" {
  command = plan

  variables {
    cpu_quota = 64
  }

  expect_failures = [
    google_cloud_quotas_quota_preference.cpus_all_regions,
    google_cloud_quotas_quota_preference.cpus_region,
  ]
}

run "cpu_quota_must_be_a_whole_number" {
  command = plan

  variables {
    cpu_quota           = 2.5
    quota_contact_email = "alice@example.com"
  }

  expect_failures = [var.cpu_quota]
}

run "cpu_quota_must_be_positive" {
  command = plan

  variables {
    cpu_quota           = 0
    quota_contact_email = "alice@example.com"
  }

  expect_failures = [var.cpu_quota]
}
"""


@needs_terraform
def test_cpu_quota_requests_both_cpu_quotas_and_reports_the_lower_grant(tmp_path: Path):
    module = tmp_path / "gcp-overflow"
    shutil.copytree(MODULE, module, ignore=shutil.ignore_patterns(".terraform*"))
    (module / "tests").mkdir()
    (module / "tests" / "cpu_quota.tftest.hcl").write_text(CPU_QUOTA_TEST)

    initialised = _terraform("init", "-backend=false", "-input=false", "-no-color", cwd=module)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr

    tested = _terraform("test", "-no-color", cwd=module)
    assert tested.returncode == 0, tested.stdout + tested.stderr


def test_the_module_carries_no_operator_values_or_state():
    # The source distribution ships everything below packaging/, so a state or variable
    # file left in the module would publish an operator's project and billing account.
    names = {path.name for path in MODULE.rglob("*") if path.is_file()}

    assert names == {"main.tf", "outputs.tf", "variables.tf", "versions.tf"}
