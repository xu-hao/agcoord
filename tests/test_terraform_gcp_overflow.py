"""Static and mock-provider checks of the Terraform module that provisions a GCP overflow project.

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


MODULE = "gcp-overflow"


@needs_terraform
def test_the_module_is_canonically_formatted():
    completed = terraform("fmt", "-check", "-diff", "-recursive", cwd=MODULES / MODULE)

    assert completed.returncode == 0, completed.stdout + completed.stderr


@needs_terraform
def test_the_module_is_valid_against_the_provider_schema(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    validated = terraform("validate", "-no-color", cwd=module)

    assert validated.returncode == 0, validated.stdout + validated.stderr


# Run against a mock provider, so nothing is created and no credentials are needed.  The job
# service account's identity is fixed, because the IAM grants that use it are validated.
MOCK_GOOGLE_PROVIDER = """
mock_provider "google" {
  override_resource {
    target = google_service_account.runner
    values = {
      name   = "projects/overflow-example/serviceAccounts/agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
      email  = "agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
      member = "serviceAccount:agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
    }
  }
}
"""

PROJECT_TEST = MOCK_GOOGLE_PROVIDER + """

variables {
  project_id      = "overflow-example"
  billing_account = "000000-000000-000000"
  region          = "europe-west4"
}

run "the_job_service_account_is_reported_for_result_caches" {
  command = apply

  assert {
    condition     = output.runner_service_account == "agcoord-overflow-runner@overflow-example.iam.gserviceaccount.com"
    error_message = "runner_service_account does not name the job service account"
  }

  assert {
    condition     = !contains(keys(google_project_service.enabled), "storage.googleapis.com")
    error_message = "the overflow project enables Cloud Storage although it holds no result cache"
  }
}
"""


@needs_terraform
def test_an_overflow_project_holds_no_result_cache(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    run_terraform_test(module, "project", PROJECT_TEST)

    # The result cache is its own module; an overflow project declares no bucket and no
    # result-cache client account, so a second project adds no second cache.
    graph = terraform("graph", cwd=module)
    assert graph.returncode == 0, graph.stdout + graph.stderr
    resources = set(re.findall(r'"(google_[a-z_]+\.[a-z_]+)"', graph.stdout))
    assert not {resource for resource in resources if resource.startswith("google_storage_")}
    assert "google_service_account.result_cache_client" not in resources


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
    module = initialised_copy(MODULE, tmp_path)
    run_terraform_test(module, "cpu_quota", CPU_QUOTA_TEST)


def test_the_module_carries_no_operator_values_or_state():
    # The source distribution ships everything below packaging/, so a state or variable
    # file left in the module would publish an operator's project and billing account.
    assert module_files(MODULE) == {"main.tf", "outputs.tf", "variables.tf", "versions.tf"}
