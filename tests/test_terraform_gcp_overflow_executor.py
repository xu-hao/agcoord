"""Static and mock-provider checks of the Terraform module for the service account executors act as.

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


MODULE = "gcp-overflow-executor"


@needs_terraform
def test_the_module_is_canonically_formatted():
    completed = terraform("fmt", "-check", "-diff", "-recursive", cwd=MODULES / MODULE)

    assert completed.returncode == 0, completed.stdout + completed.stderr


@needs_terraform
def test_the_module_is_valid_against_the_provider_schema(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    validated = terraform("validate", "-no-color", cwd=module)

    assert validated.returncode == 0, validated.stdout + validated.stderr


EXECUTOR_TEST = """
mock_provider "google" {
  override_resource {
    target = google_service_account.executor
    values = {
      email = "agcoord-overflow-executor@admin-example.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "admin-example"
}

run "the_account_is_created_without_an_exemption_by_default" {
  command = apply

  assert {
    condition = (
      google_service_account.executor.project == "admin-example" &&
      google_service_account.executor.account_id == "agcoord-overflow-executor"
    )
    error_message = "the executor account is not agcoord-overflow-executor in the given project"
  }

  assert {
    condition     = output.email == "agcoord-overflow-executor@admin-example.iam.gserviceaccount.com"
    error_message = "email does not name the executor account"
  }

  assert {
    condition = (
      length(google_org_policy_policy.allow_executor_key_creation) == 0 &&
      toset(keys(google_project_service.enabled)) == toset(["iam.googleapis.com"])
    )
    error_message = "the module overrides an organization policy, or enables its API, unasked"
  }
}

run "the_project_can_be_exempted_from_the_key_creation_constraint" {
  command = apply

  variables {
    exempt_key_creation_org_policy = true
  }

  assert {
    condition = (
      google_org_policy_policy.allow_executor_key_creation[0].name ==
      "projects/admin-example/policies/iam.disableServiceAccountKeyCreation" &&
      google_org_policy_policy.allow_executor_key_creation[0].parent == "projects/admin-example" &&
      one(one(google_org_policy_policy.allow_executor_key_creation[0].spec).rules).enforce == "FALSE" &&
      contains(keys(google_project_service.enabled), "orgpolicy.googleapis.com")
    )
    error_message = "the exemption does not lift iam.disableServiceAccountKeyCreation on this project alone"
  }
}

run "the_account_id_must_be_a_valid_service_account_id" {
  command = plan

  variables {
    account_id = "Executor"
  }

  expect_failures = [var.account_id]
}
"""


@needs_terraform
def test_the_account_holds_no_role_and_its_project_is_exempted_only_on_request(tmp_path: Path):
    module = initialised_copy(MODULE, tmp_path)
    run_terraform_test(module, "executor", EXECUTOR_TEST)

    # The account's powers come only from the overflow projects that list it, so the module
    # itself grants it nothing.
    graph = terraform("graph", cwd=module)
    assert graph.returncode == 0, graph.stdout + graph.stderr
    assert not re.findall(r'"(google_[a-z_]+_iam_[a-z_]+\.[a-z_]+)"', graph.stdout)


def test_the_module_carries_no_operator_values_or_state():
    # The source distribution ships everything below packaging/, so a state or variable
    # file left in the module would publish an operator's project.
    assert module_files(MODULE) == {"main.tf", "outputs.tf", "variables.tf", "versions.tf"}


# The operator root the coordinator guide shows: one executor account, in the first of two
# overflow projects that do not exist yet, run jobs in both.  Its email is known only after
# apply, so the plan proves the projects' grants do not need it to be known earlier.
SEVERAL_PROJECTS_ROOT = """
provider "google" {}

provider "google" {
  alias = "second"
}

module "overflow" {
  source = "MODULES/gcp-overflow"

  project_id      = "overflow-one"
  billing_account = "000000-000000-000000"
  executors       = { executor = module.executor.email }
}

module "overflow_second" {
  source    = "MODULES/gcp-overflow"
  providers = { google = google.second }

  project_id      = "overflow-two"
  billing_account = "111111-111111-111111"
  executors       = { executor = module.executor.email }
}

module "executor" {
  source = "MODULES/gcp-overflow-executor"

  project_id = module.overflow.project_id
}
"""

SEVERAL_PROJECTS_TEST = """
mock_provider "google" {}

mock_provider "google" {
  alias = "second"
}

# The plan fails outright if a grant's key is unknown until apply.
run "one_new_account_runs_jobs_in_two_new_projects" {
  command = plan
}
"""


@needs_terraform
def test_one_new_executor_account_can_run_jobs_in_two_new_projects_in_a_single_plan(
    tmp_path: Path,
):
    root = tmp_path / "root"
    root.mkdir()
    (root / "main.tf").write_text(SEVERAL_PROJECTS_ROOT.replace("MODULES", str(MODULES)))
    initialised = terraform("init", "-backend=false", "-input=false", "-no-color", cwd=root)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr

    run_terraform_test(root, "several_projects", SEVERAL_PROJECTS_TEST)
