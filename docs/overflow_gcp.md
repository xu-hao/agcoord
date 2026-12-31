# Set up a Google Cloud overflow pool

Use this guide after [preparing the repository for overflow](overflow.md). Both
executors build images on the broker's machine. On a managed host the admitted worker
needs a daemon-backed local container runtime. Run the
[local runtime probe](overflow.md#check-the-local-container-runtime) before setting up
Google Cloud. The executor also needs the Google Cloud CLI. Terraform provisions the
projects, registry, and identities. The modules require Terraform 1.5 or later and
the Google provider 6.0 or later. This guide covers operator setup; the
[Batch](coordinator.md#gcp-batch-executor),
[Cloud Run](coordinator.md#gcp-cloud-run-executor), and
[pool contracts](coordinator.md#overflow-pools) define execution and failure behavior.

Follow this sequence for a first pool:

1. Provision a [project](#gcp-project-for-overflow-executors) using the
   [operator setup steps](#manual-and-operator-setup-steps).
2. For unattended operation, configure an [executor service account](#gcp-executor-service-account).
3. Choose [Batch or Cloud Run and register the pool](#register-a-batch-or-cloud-run-pool).
4. Optionally connect the [shared result cache](#gcp-result-cache).
5. [Smoke-test and maintain the pool](#smoke-test-and-day-2-operation).

Keep project IDs, account emails, credentials, and Terraform state in operator
configuration outside repositories. Examples below use placeholder project names.

## GCP project for overflow executors

The executors that run jobs on Google Cloud need a project with billing, an image repository,
and an identity for the job machines. The Terraform module in
`packaging/terraform/gcp-overflow/` provides them as infrastructure as code. It manages:

- the project and its billing link, with deletion prevented;
- the Artifact Registry, Batch, Cloud Run, Compute Engine, Cloud Logging, and IAM APIs;
- one Docker repository in Artifact Registry, whose cleanup policies delete images under the
  `run` package after `job_image_retention_days` (default 2) and under the `toolchain` package
  after `toolchain_image_retention_days` (default 30). An executor deletes a job's image itself
  when the job ends; the policies are the backstop for an executor that was killed first;
- a service account for job machines that may only report to Batch, write logs, and read that
  repository; a [result cache](#gcp-result-cache) that lists it also lets it read and add
  entries there. It holds no forge credentials;
- for each member of the optional `submitters` set, the grants to push images, start jobs as the
  job service account, and read job output. An identity with equivalent project permissions needs no duplicate grants;
- the same grants for each service account in the optional `executors` map, from a label of your
  choosing to the email of an [executor service account](#gcp-executor-service-account) that
  pools act as;
- when `cpu_quota` is set (default `null`), the Cloud Quotas API and a request for that many CPUs
  for Batch VMs under both the project-wide Compute Engine quota
  `CPUS-ALL-REGIONS-per-project` and the `CPUS-per-project-region` quota in `region`.
  `quota_contact_email`, required with it, is the contact Google needs for an increase.

The result cache is a separate module, `packaging/terraform/gcp-result-cache/`, described under
[GCP result cache](#gcp-result-cache), so any number of overflow projects share one cache.
The modules do not start job machines. Compute is created by an executor for a job;
registry storage and cached results have their own cloud charges. The modules have no provider
configuration, so call them from a small root of your own, kept outside any repository:

```hcl
variable "project_id" { type = string }
variable "billing_account" { type = string }

provider "google" {}

module "overflow" {
  source = "/path/to/agcoord/packaging/terraform/gcp-overflow"

  project_id      = var.project_id
  billing_account = var.billing_account
}

module "result_cache" {
  source = "/path/to/agcoord/packaging/terraform/gcp-result-cache"

  project_id = module.overflow.project_id
  runners    = { overflow = module.overflow.runner_service_account }
}

output "overflow" {
  value = module.overflow
}

output "result_cache" {
  value = module.result_cache
}
```

`project_id` and `billing_account` are required. `region` defaults to `us-central1`,
`repository_id` to `agcoord-overflow`, `cpu_quota` and `quota_contact_email` to `null`, and
`org_id` or `folder_id` place the project when an organization requires it. The outputs are the
facts an executor needs: `project_id`, `region`, `registry` (the image path prefix),
`runner_service_account`, and the two package names. For **Batch**, `granted_cpu_quota` gives
the lower of the two granted Compute Engine CPU limits, or `null` without `cpu_quota`.

A Batch pool's `capacities.cpu` must fit the project's Compute Engine CPU quotas. When a VM
cannot start within those limits, the placed job holds pool capacity while it waits. When the
start wait runs out the job is stopped and requeued with nothing charged, and the pool enters a
[capacity backoff](coordinator.md#capacity-backoff) that grows with each consecutive timeout; such timeouts
never mark the pool unavailable and never end the job. Google decides each request,
and may hold a new project [ineligible for an increase](#scale-batch-quotas-manually) until it
has usage history. `granted_cpu_quota` shows Google's decision after
`terraform apply -refresh-only` picks it up. Without `cpu_quota`, read the two
limits from `gcloud compute project-info describe`
(`CPUS_ALL_REGIONS`) and `gcloud compute regions describe REGION` (`CPUS`). Returning `cpu_quota`
to `null` removes the requests from Terraform state without lowering either quota.

Those two quotas are not the only CPU limits. Compute Engine also counts the CPUs of each
machine family in a region: newer series such as `c3d`, `c4`, `c4d`, and `n4` under
`CPUS_PER_VM_FAMILY`, which has one limit per family, and others under a quota of their own
such as `C3_CPUS`, `C2D_CPUS`, `N2_CPUS`, `N2D_CPUS`, `T2D_CPUS`, or `E2_CPUS`. Spot machines
are also counted under `PREEMPTIBLE_CPUS` where a project has that quota. A pool that names a
family with `--machine-type` or `--machine-family` therefore needs that family's quota as well
as `CPUS_ALL_REGIONS`; `cpu_quota` and `granted_cpu_quota` cover neither. Read a region's family
quotas from `gcloud compute regions describe REGION` and from the project's quota page. External
IP addresses and VM instances have regional quotas too;
[Scale Batch quotas manually](#scale-batch-quotas-manually) covers inspecting and raising all of
them, and sizing the pool from the result. A pool that lists several machine types
[falls back](coordinator.md#gcp-batch-machine-types-and-fallback) to the next one at once when
the family quota of the one in use is exhausted, or when Batch reports a zone without such a
machine available; a job held by `CPUS`, `CPUS_ALL_REGIONS`, or `IN_USE_ADDRESSES` waits for
`--fallback-wait` instead, because the next machine type may meet those too.

**Cloud Run jobs** have separate regional CPU, memory, and execution quotas. Size the
Cloud Run pool from those limits in the target project and region. The Terraform
`granted_cpu_quota` output covers Batch VMs only. See Google's
[Cloud Run quotas and limits](https://cloud.google.com/run/quotas).

**Cloud Logging reads** have a quota that both kinds of pool share. The executor reads the log of
every running job at each poll, every five seconds by default, so one job takes 12 reads a minute.
Google counts all reads of a project together and by default allows 60 a minute, and 60 for one
account: five running jobs use that up, and 24 need 288. Refused reads do not change a job's exit
status, but its log then reports `temporarily unable to read job output from Cloud Logging` and
shows the output late. Reading log entries costs nothing, so raise both limits before a pool runs
more than a few jobs at once. Show the limits in force:

```bash
for quota in ReadRequestsPerMinutePerProject ReadRequestsPerMinutePerUser; do
  gcloud beta quotas info describe "$quota" --service=logging.googleapis.com \
    --project=PROJECT --format='value(quotaId, dimensionsInfos[0].details.value)'
done
```

Ask for a higher one, once for each name. Google requires a contact address whose account may
change the project's quotas, and decides on the request itself:

```bash
gcloud beta quotas preferences create --service=logging.googleapis.com --project=PROJECT \
  --quota-id=ReadRequestsPerMinutePerProject --preferred-value=600 --email=EMAIL \
  --justification="Reads the logs of up to 24 concurrent Batch jobs every five seconds"
```

`--poll-interval SECONDS` in the pool's `executor` is the alternative: at 30 seconds, 24 jobs need
48 reads a minute, and a job's output and end are noticed later.

Terraform state and variable files name your project and billing account. They are operator
state, like the broker's `config.json`: keep them in that root, never in a repository. The
provider reads application default credentials, or a short-lived token from
`GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token)"`. To adopt a project that already
exists, `terraform import` it, and any repository or enabled API it already has, before the
first apply. For mapping `terraform -chdir="$HOME/.config/agcoord/gcp-overflow" output -json overflow`
and raw byte capacities into the running broker's `config.json`, see
[updating configuration and overflow pools on a live host](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).

### Manual and operator setup steps

Provisioning or cutting over a Google Cloud overflow project combines Terraform with a small set
of operator-only steps that remain outside Terraform state:

1. **Authenticate `gcloud` and verify organization and billing permissions.** Sign in as the
   operator who will create the project and inspect the target organization (when using one) and
   an open billing account:

   ```bash
   gcloud auth login
   gcloud organizations list
   gcloud billing accounts list --filter="open=true"
   ```

   Creating a project under an organization and linking billing requires
   `roles/resourcemanager.projectCreator` on the organization (or folder) and
   `roles/billing.user` (or `roles/billing.admin`) on the billing account. See
   [Google Cloud project creation permissions](https://cloud.google.com/resource-manager/docs/creating-managing-projects).

2. **Grant `roles/orgpolicy.policyAdmin` when overriding an organization key-creation policy.**
   New Google Cloud Organizations enforce `iam.disableServiceAccountKeyCreation` by default, which
   blocks `create-result-cache-key` unless the result cache's project overrides the constraint. To
   let the result-cache module apply that project-scoped exemption
   (`exempt_key_creation_org_policy = true`), an
   organization administrator must grant the applying operator `roles/orgpolicy.policyAdmin` on
   the organization:

   ```bash
   gcloud organizations add-iam-policy-binding 123456789012 \
     --member="user:alice@example.com" \
     --role="roles/orgpolicy.policyAdmin"
   ```

   Leave `exempt_key_creation_org_policy` at `false` when the project is not under an organization
   that enforces `iam.disableServiceAccountKeyCreation` or when workstations do not mint a
   result-cache key. See [Google Cloud key policy troubleshooting](https://cloud.google.com/iam/docs/troubleshoot-org-policies).

3. **Create the uncommitted operator Terraform root and apply the module.** Keep the root and its
   state outside any repository, restricted to the operator's user:

   ```bash
   umask 077
   mkdir -p ~/.config/agcoord/gcp-overflow
   chmod 0700 ~/.config/agcoord/gcp-overflow
   ```

   Write `~/.config/agcoord/gcp-overflow/main.tf` and a mode-`0600`
   `~/.config/agcoord/gcp-overflow/terraform.tfvars` with your `project_id` and `billing_account`.
   For `org_id` (or `folder_id`), declare the root variable and pass it to the overflow module.
   Set `exempt_key_creation_org_policy = true` on the
   result-cache module when step 2 applies, then
   initialize, apply with a short-lived OAuth token from `gcloud`, and inspect the module outputs.
   Use that token for later refreshes or other commands that contact Google too:

   ```bash
   terraform -chdir="$HOME/.config/agcoord/gcp-overflow" init
   GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token)" \
     terraform -chdir="$HOME/.config/agcoord/gcp-overflow" apply
   terraform -chdir="$HOME/.config/agcoord/gcp-overflow" output -json overflow
   terraform -chdir="$HOME/.config/agcoord/gcp-overflow" output -json result_cache
   ```

4. **If using the cache, mint the confined workstation key outside Terraform state.** Using the cache's
   project and the `result_cache_client_email` output from step 3, create the mode-`0600` client
   key on each submitting workstation:

   ```bash
   agc overflow-gcp-batch create-result-cache-key \
     --project my-overflow-project \
     --iam-account agcoord-result-cache-client@my-overflow-project.iam.gserviceaccount.com
   ```

   When rotating a key or migrating a workstation to a new overflow project, pass `--replace` and
   run the printed `gcloud iam service-accounts keys delete` command to revoke the replaced key.

5. **Wire or cut over the live host configuration, verify overflow placement, and retire any old
   project.** Drain the broker, merge the `terraform output -json overflow` fields into
   the same spool's `config.json`, validate the new pool with `agc --json list`, and resume and restart
   `agcoord-broker.service` as detailed in
   [updating configuration and overflow pools on a live host](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).
   Use [pool registration and the smoke test](#register-a-batch-or-cloud-run-pool) to confirm
   image push, Batch or Cloud Run execution, log relay, and, if configured, result-cache access. If repositories point a remote cache at the
   result-cache module's `result_cache_url` (`gs://my-overflow-project-result-cache`) and the cache
   moved to another project, update their submitting
   environment to the new bucket URL, and retire or shut down any superseded overflow project only
   after every broker and workstation cache has cut over.

### Scale Batch quotas manually

Terraform's `cpu_quota` requests only the project-wide and regional CPU quotas. Use these steps
to raise the others, or to manage all of them without Terraform. Limits differ by project,
billing account, and region, and change over time, so read the live values instead of assuming a
default. While `cpu_quota` is set, change those two quotas through Terraform, because a later
apply can undo a manual change.

Four kinds of Compute Engine quota limit how many Batch VMs run at once:

| Quota | Quota ID | What it limits |
| --- | --- | --- |
| Project-wide CPUs | `CPUS-ALL-REGIONS-per-project` | Total vCPUs across every region of the project. |
| Regional and VM-family CPUs | `CPUS-per-project-region`; `CPUS-PER-VM-FAMILY-per-project-region` for newer series; `<FAMILY>-CPUS-per-project-region` for older families | vCPUs in `REGION`, in total or for one family. Check every family the pool can fall back to. |
| Regional external IP addresses | `IN-USE-ADDRESSES-per-project-region` | Concurrent VMs in `REGION`: on default networking each Batch VM holds one ephemeral external IP, even when CPU quota remains. |
| Regional VM instances | `INSTANCES-per-project-region` | Concurrent VMs in `REGION`. It must cover `ceil(capacities.cpu / smallest_job_cpus)`, where `smallest_job_cpus` is the smallest CPU claim the pool accepts. |

#### Inspect limits and eligibility

These commands only read:

```bash
# Project-wide limits and usage, including CPUS_ALL_REGIONS
gcloud compute project-info describe --project=PROJECT_ID

# Regional limits and usage: CPUs, older families, external IPs, and instances
gcloud compute regions describe REGION --project=PROJECT_ID

# One quota: its limit for each region or family, and whether it can be increased
gcloud beta quotas info describe QUOTA_ID \
  --service=compute.googleapis.com --project=PROJECT_ID

# Earlier requests, with their preferred and granted values
gcloud beta quotas preferences list --project=PROJECT_ID
```

Check `quotaIncreaseEligibility` in the `quotas info describe` output first. Google often holds
new projects and billing accounts ineligible until they have real usage history. In that case,
run the pool within its current limits and check again later.

#### Request an increase

Each request is a quota preference with a `PREFERENCE_ID` of your choosing. If
`preferences list` already shows one for the same quota and dimensions, reuse its ID.
`--allow-missing` creates the preference if it does not exist. `CONTACT_EMAIL` must belong to an
account with quota update permission on the project. Add `--validate-only` to check a request
without sending it.

```bash
# Project-wide CPUs
gcloud beta quotas preferences update PREFERENCE_ID \
  --service=compute.googleapis.com --project=PROJECT_ID \
  --quota-id=CPUS-ALL-REGIONS-per-project \
  --preferred-value=TARGET_CPUS --email=CONTACT_EMAIL --allow-missing

# CPUs of one newer VM family in one region
gcloud beta quotas preferences update PREFERENCE_ID \
  --service=compute.googleapis.com --project=PROJECT_ID \
  --quota-id=CPUS-PER-VM-FAMILY-per-project-region \
  --dimensions=region=REGION,vm_family=VM_FAMILY \
  --preferred-value=TARGET_CPUS --email=CONTACT_EMAIL --allow-missing

# External IP addresses in one region
gcloud beta quotas preferences update PREFERENCE_ID \
  --service=compute.googleapis.com --project=PROJECT_ID \
  --quota-id=IN-USE-ADDRESSES-per-project-region \
  --dimensions=region=REGION \
  --preferred-value=TARGET_VMS --email=CONTACT_EMAIL --allow-missing

# VM instances in one region
gcloud beta quotas preferences update PREFERENCE_ID \
  --service=compute.googleapis.com --project=PROJECT_ID \
  --quota-id=INSTANCES-per-project-region \
  --dimensions=region=REGION \
  --preferred-value=TARGET_VMS --email=CONTACT_EMAIL --allow-missing
```

Write `VM_FAMILY` as `quotas info describe` prints it. For `CPUS-per-project-region` or an older
family's quota, use the regional form with that quota ID and `TARGET_CPUS`.

An accepted command is not a granted increase. Run `preferences list` again and compare
`grantedValue` with `preferredValue`:

- **Partial approval:** `grantedValue` is lower than `preferredValue`, as can happen for VM-family
  CPUs. Size the pool from the granted value.
- **Denial:** the limit does not move. Google may refuse a large jump outright, notably for
  `CPUS-ALL-REGIONS-per-project`. Retry with a smaller step, such as the granted VM-family limit,
  request a review on the Quotas page of the Google Cloud console, or spread the load across
  [several overflow projects](#several-overflow-projects).

#### Size the pool to the granted quotas

The lowest of the granted limits decides what the pool can run, so raising one alone may
change nothing. Leave room for anything else that uses the project, then set in `config.json`:

- `capacities.cpu` within the lowest CPU limit that applies: project-wide, regional, and VM-family.
  Quotas count the vCPUs of the machine, which can exceed the job's claim when the claim falls
  between machine sizes or needs a larger machine for its memory.
- `capacities.jobs` within the external IP and instance limits, since each job runs on its own VM.
- `capacities.memory`, `tmpfs`, and `tmpfs_inodes` in proportion to `capacities.cpu`, following
  what your jobs claim, so that none of them fills up long before the CPUs do.
- `budget.cpu_hours_per_day` in the same proportion, if the larger pool should also be allowed to
  spend more.

Jobs that claim much memory per CPU use less CPU quota with a series flag such as
`--machine-family c3d`, which can select `standard` and `highmem` shapes. A flag limited to
`c3d-highcpu` has to pick a machine with more vCPUs to reach the same memory.

Changes to `overflow_pools` take effect at the next broker restart. Follow
[updating configuration and overflow pools on a live host](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).

### Several overflow projects

Each project's Compute Engine quotas limit the number of Batch VMs it can run at once. A broker
can place jobs in several projects, each its own pool, including projects that belong to
different Google accounts and billing accounts. Configure one overflow module instance per
project in the same operator root, and one result cache that lists every project's job service
account, so a check reuses results wherever it runs. A project of another account gets its own
provider, given that account's short-lived token; the cache's own project grants the other
projects, so no account needs rights in another account's project:

```hcl
# Extend the root above; also declare second_project_id and second_billing_account.
variable "second_access_token" {
  type      = string
  sensitive = true
}

provider "google" {}

provider "google" {
  alias        = "second"
  access_token = var.second_access_token
}

module "overflow" {
  source = "/path/to/agcoord/packaging/terraform/gcp-overflow"

  project_id      = var.project_id
  billing_account = var.billing_account
}

module "overflow_second" {
  source    = "/path/to/agcoord/packaging/terraform/gcp-overflow"
  providers = { google = google.second }

  project_id      = var.second_project_id
  billing_account = var.second_billing_account
}

module "result_cache" {
  source = "/path/to/agcoord/packaging/terraform/gcp-result-cache"

  project_id = module.overflow.project_id
  runners = {
    overflow        = module.overflow.runner_service_account
    overflow_second = module.overflow_second.runner_service_account
  }
}

output "overflow" {
  value = module.overflow
}

output "overflow_second" {
  value = module.overflow_second
}

output "result_cache" {
  value = module.result_cache
}
```

Apply it with a token for each account; `gcloud auth login` both accounts first:

```bash
GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token --account=alice@example.com)" \
TF_VAR_second_access_token="$(gcloud auth print-access-token --account=ops@example.org)" \
  terraform -chdir="$HOME/.config/agcoord/gcp-overflow" apply
```

Add a third project the same way. The broker then gets one pool per project, each executor
naming its project, registry, job service account, and the account it acts as. Size each
Batch pool from [that project's granted quotas](#size-the-pool-to-the-granted-quotas).

```json
"overflow_pools": [
  {
    "name": "gcp-batch",
    "capacities": {"jobs": 4, "cpu": 12, "memory": 68719476736},
    "executor": [
      "agc", "overflow-gcp-batch", "--account", "alice@example.com",
      "--project", "my-overflow-project", "--region", "us-central1",
      "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
      "--service-account", "agcoord-overflow-runner@my-overflow-project.iam.gserviceaccount.com"
    ],
    "max_runtime": 3600
  },
  {
    "name": "gcp-batch-second",
    "capacities": {"jobs": 4, "cpu": 12, "memory": 68719476736},
    "executor": [
      "agc", "overflow-gcp-batch", "--account", "ops@example.org",
      "--project", "my-second-overflow-project", "--region", "us-central1",
      "--registry", "us-central1-docker.pkg.dev/my-second-overflow-project/agcoord-overflow",
      "--service-account", "agcoord-overflow-runner@my-second-overflow-project.iam.gserviceaccount.com"
    ],
    "max_runtime": 3600
  }
]
```

The broker places a job in the first pool with room, so it fills the pools in order, and each
pool keeps its own `budget`. Repositories point their cache at the one `result_cache_url`, and
workstations hold its one result-cache client key, whichever pool a job lands in. Each pool's
`gcloud` account must stay signed in: a pool whose account can no longer get a token returns pre-start failures and may trip
its circuit breaker. A person's login lapses, so pools that must keep running act as an
[executor service account](#gcp-executor-service-account) instead, which needs no one to sign in
again.

### Moving a result cache out of the overflow module

Before 0.10.8 the overflow module created the result cache itself. A root applied with that
module moves the bucket, the client account, and their grants into a `result_cache` module
instance with `moved` blocks, so Terraform renames them in its state instead of deleting the
bucket's entries and the client account whose keys workstations hold. Add the module with the
bucket's existing location and retention, list the project's own job service account under a
label, and add these blocks to the root, with that label in the two grant addresses:

```hcl
module "result_cache" {
  source = "/path/to/agcoord/packaging/terraform/gcp-result-cache"

  project_id = module.overflow.project_id
  location   = module.overflow.region
  runners    = { overflow = module.overflow.runner_service_account }
}

moved {
  from = module.overflow.google_storage_bucket.result_cache
  to   = module.result_cache.google_storage_bucket.result_cache
}

moved {
  from = module.overflow.google_service_account.result_cache_client
  to   = module.result_cache.google_service_account.result_cache_client
}

moved {
  from = module.overflow.google_storage_bucket_iam_member.client_result_cache_access
  to   = module.result_cache.google_storage_bucket_iam_member.client_result_cache_access
}

moved {
  from = module.overflow.google_storage_bucket_iam_member.runner_result_cache_access["roles/storage.objectViewer"]
  to   = module.result_cache.google_storage_bucket_iam_member.runner_result_cache_access["overflow roles/storage.objectViewer"]
}

moved {
  from = module.overflow.google_storage_bucket_iam_member.runner_result_cache_access["roles/storage.objectCreator"]
  to   = module.result_cache.google_storage_bucket_iam_member.runner_result_cache_access["overflow roles/storage.objectCreator"]
}

moved {
  from = module.overflow.google_project_service.enabled["storage.googleapis.com"]
  to   = module.result_cache.google_project_service.enabled["storage.googleapis.com"]
}
```

A root that had set `result_cache_retention_days` passes the same value as `retention_days`. A
root that had set `exempt_key_creation_org_policy = true` on the overflow module sets it on the
result-cache module instead and also moves
`module.overflow.google_org_policy_policy.allow_result_cache_key_creation[0]` and
`module.overflow.google_project_service.enabled["orgpolicy.googleapis.com"]` to the same
addresses under `module.result_cache`. `terraform plan` then shows the moves, the Cloud IAM API
enabled once more from the new module, and no resource destroyed; do not apply a plan that
destroys the bucket or the client account.

## GCP result cache

A job machine exists only for one run, so a cache a check writes inside it, such as a
content-addressed test-result or build cache, is lost with the machine, and the next job computes
everything again. The Terraform module in `packaging/terraform/gcp-result-cache/` gives such a
cache a place that outlives the machine and that the submitting workstations share with the jobs
they place, in whichever overflow project those jobs run. It manages, in the existing project
`project_id` (usually an overflow project's `project_id` output):

- the Cloud Storage and IAM APIs;
- a private bucket, `PROJECT_ID-result-cache` in `location` (default `us-central1`; use the jobs'
  region);
- a result-cache client service account, `agcoord-result-cache-client`, that may only read and
  add to the bucket, for workstations;
- the grants for every job service account in `runners`, a map from a label of your choosing,
  such as the overflow module instance's name, to that project's `runner_service_account`
  output. The labels, not the emails, key the grants, because a project created in the same
  apply has no email until then;
- when `exempt_key_creation_org_policy = true` (default `false`), the Organization Policy API
  (`orgpolicy.googleapis.com`) and a project-scoped `google_org_policy_policy` override on
  `projects/PROJECT_ID/policies/iam.disableServiceAccountKeyCreation` (`enforce = "FALSE"`), so
  `create-result-cache-key` can mint a workstation key inside an organization that enforces
  `iam.disableServiceAccountKeyCreation` without weakening the constraint on any other project.

Its outputs are `result_cache_url`, the bucket's `gs://` URL, and `result_cache_client_email`, the
client service account's email.

The bucket is private: uniform bucket-level access is on, so no object carries its own access
list, and public access prevention is enforced, so no grant can make it public. Objects are
deleted `retention_days` (default 30) days after they were written; a job that misses an expired
entry computes the result again. Using the bucket is optional: a repository that does not point
its cache at it leaves it empty, and an empty bucket costs nothing.

The module grants the bucket to exactly these identities, each with
`roles/storage.objectViewer` (read and list objects) and `roles/storage.objectCreator` (create
objects):

- each job service account in `runners`, the `runner_service_account` outputs of the overflow
  projects whose jobs use the cache, so every command those jobs run, including the code under
  test, holds these powers;
- the result-cache client service account, so any process that can read a workstation's key for
  it holds them.

Neither role can delete an object, and replacing an existing object needs the delete permission,
so no automated identity can remove or overwrite a cached result. A repository's cache tool must
therefore add each entry only when its name is absent, for example by uploading with the
`ifGenerationMatch=0` precondition, and treat a refused write of an existing name as an entry
that is already stored. Members of `submitters` get no grant on the bucket; their workstations
use the client service account. Project owners keep full control through their project role, so
deleting or replacing entries, such as removing a false entry or emptying the cache, is an
administrator action that a project owner performs with their own credentials, for example
`gcloud storage rm gs://my-overflow-project-result-cache/PATH`.

Anyone who can add to the bucket can cause cached results to be reused, so a writer can make a
later check report a result it never computed. Give the client service account's key only to
workstations whose checks you would accept, and do not grant the bucket to anyone else. A
repository's cache should key its entries by everything that determines the result, so an entry
is reused only for the same inputs, but that key does not protect against a writer who stores a
false entry under a correct key before the true one exists.

A workstation reaches the bucket with a key for the client service account. A project owner
creates it outside Terraform, so no private key enters Terraform state, with one command on the
workstation:

```bash
agc overflow-gcp-batch create-result-cache-key \
  --project my-overflow-project \
  --iam-account agcoord-result-cache-client@my-overflow-project.iam.gserviceaccount.com
```

For key installation, rotation, local credential injection, and the remote credential
boundary, see the [result-cache contract](coordinator.md#gcp-result-cache).

AGCoord itself never reads or writes the bucket; the repository's own cache tool does. To point
a repository's cache at it:

1. Give the repository's cache tool the bucket as its remote location, read from an environment
   variable the repository chooses, so the project's URL stays operator state rather than a
   committed value. A Batch or Cloud Run job reaches Cloud Storage as the job service account
   through its machine's own credentials; a submitting workstation uses the client service
   account's key.
2. Set that variable to the `result_cache_url` output in the environment that submits the job,
   for example `CHECK_CACHE_URL=gs://my-overflow-project-result-cache`.
3. Add `--env CHECK_CACHE_URL` to each Google Cloud pool's `executor`, so the variable reaches the
   job's container; by default the container receives none of the submitter's environment.
   `GOOGLE_APPLICATION_CREDENTIALS` is never passed: a job uses the job service account.

A job that runs locally reads and adds to the same bucket with the workstation's client key,
which the broker gives it as described above, so local and overflow runs share one cache.

## GCP executor service account

An executor acts through a `gcloud` login. A person's login lapses: an organization's
reauthentication policy, such as Google Cloud session control, ends it after a set number of hours,
and a password change or revoked token ends it at once. From then until someone signs in again,
authentication failures before a remote job starts return exit 123 and requeue the
job, counting toward the pool's [circuit breaker](coordinator.md#overflow-pools). A pool that acts as a service account signed in from a
key file does not lapse.

The Terraform module in `packaging/terraform/gcp-overflow-executor/` creates that account in the
existing project `project_id`, usually one of the overflow projects. It manages:

- the IAM API;
- the service account `agcoord-overflow-executor` (`account_id` renames it), to which the module
  grants no role;
- when `exempt_key_creation_org_policy = true` (default `false`), the same project-scoped override
  of `iam.disableServiceAccountKeyCreation` as the [result cache](#gcp-result-cache) module, so its
  key can be created inside an organization that enforces the constraint. Only one configuration
  may manage a project's override, so leave it `false` when the result-cache module in the same
  project already sets it.

Its output `email` is the account's email. The account gets its powers only from the overflow
projects that list it in their `executors` map, each under a label; the labels, not the emails,
key the grants, because an account created in the same apply has no email until then. In each
such project it gets exactly what a member of `submitters` gets, which covers every call an
executor makes:

- `roles/batch.jobsEditor` on the project, to submit, describe, cancel, and delete Batch jobs
  and read their tasks;
- `roles/run.developer` on the project, to create, run, describe, and delete Cloud Run jobs;
- `roles/logging.viewer` on the project, to read the job's output;
- `roles/serviceusage.serviceUsageConsumer` on the project, whose `serviceusage.services.use`
  Google requires for every `gcloud logging` command, and for every call `gcloud` makes for a
  person, because it bills those calls to the project;
- `roles/artifactregistry.repoAdmin` on the job image repository alone, to push the job's image
  and delete it afterwards;
- `roles/iam.serviceAccountUser` on the job service account alone, to start jobs as it.

One account can run the jobs of every project, including projects of other Google accounts:

```hcl
module "executor" {
  source = "/path/to/agcoord/packaging/terraform/gcp-overflow-executor"

  project_id = module.overflow.project_id
}

module "overflow" {
  source = "/path/to/agcoord/packaging/terraform/gcp-overflow"

  project_id      = var.project_id
  billing_account = var.billing_account
  executors       = { executor = module.executor.email }
}

module "overflow_second" {
  source    = "/path/to/agcoord/packaging/terraform/gcp-overflow"
  providers = { google = google.second }

  project_id      = var.second_project_id
  billing_account = var.second_billing_account
  executors       = { executor = module.executor.email }
}

output "executor" {
  value = module.executor
}
```

A project owner then creates the account's key on the machine that runs the broker, outside
Terraform so no private key enters Terraform state:

```bash
agc overflow-gcp-batch create-executor-key \
  --project my-overflow-project \
  --iam-account agcoord-overflow-executor@my-overflow-project.iam.gserviceaccount.com
```

The [executor identity contract](coordinator.md#gcp-executor-service-account) defines
key options and storage. Put the newly created key to use:

1. Sign `gcloud` in as the account, as the user the broker runs as:

   ```bash
   gcloud auth activate-service-account \
     agcoord-overflow-executor@my-overflow-project.iam.gserviceaccount.com \
     --key-file="$HOME/.config/agcoord/overflow-executor.json"
   ```

   `gcloud` keeps its own copy of the credential and also makes the account its active account;
   `gcloud config set account YOUR_ACCOUNT` switches back to your own.
2. Give each Google Cloud pool's `executor` `--account
   agcoord-overflow-executor@my-overflow-project.iam.gserviceaccount.com`, together with
   `--service-account` set to that project's `runner_service_account` output. The account may
   start jobs only as that job service account; without `--service-account`, Google would run the
   job as the project's Compute Engine default service account, which the account cannot act as,
   and every job would fail to start. A pool's executor changes with the broker's
   configuration.

A key does not lapse, which is the point, but it is a long-lived secret: whoever reads it holds
the grants above in every project that lists the account. That lets them run and delete Batch jobs,
create, change, or delete any Cloud Run resource, push and delete images in the job repository,
and read the projects' logs. They get nothing outside those projects, and less than a project
owner's own `gcloud` login holds. Keep it, and the `gcloud` configuration directory that holds its copy, readable only
by the broker's user. Rotate it with `--replace`, which writes the new key in place of the old
file, then activate the new key and only then revoke the old one with the `gcloud iam
service-accounts keys delete` command the output prints: `gcloud` keeps using the old key until
the new one is activated. `gcloud iam service-accounts keys list --iam-account EMAIL` lists the
account's keys.

Impersonation does not solve the same problem. `gcloud --impersonate-service-account=EMAIL`, or
the `auth/impersonate_service_account` property, asks for the service account's token with the
person's own login on every call, so it stops the moment that login lapses. The executor account
is also distinct from the result-cache client account: a workstation's result-cache key lets jobs
reach the cache, and the executor key lets the executor reach the projects; neither is ever
passed to a placed job.

## Register a Batch or Cloud Run pool

Choose Batch for VM-backed jobs, privileged containers, or enforced scratch inode and
executable-mount requirements. Choose Cloud Run for jobs that fit its supported sizes
and limits; read the [Cloud Run restrictions](coordinator.md#gcp-cloud-run-executor)
before adding it. These are pool entries to merge into `overflow_pools` in the broker's
`config.json`, not complete host configurations.

### Batch

```json
{
  "name": "cloud",
  "capacities": {"jobs": 4, "cpu": 64, "memory": 274877906944},
  "max_claim": {"cpu": 32},
  "executor": [
    "agc", "overflow-gcp-batch",
    "--project", "my-overflow-project",
    "--region", "us-central1",
    "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
    "--service-account", "agcoord-overflow-runner@my-overflow-project.iam.gserviceaccount.com"
  ],
  "wait_threshold": 300,
  "max_runtime": 3600,
  "budget": {"cpu_hours_per_day": 100}
}
```

Replace the project, region, registry, and runner email with the Terraform outputs.
Size `capacities` from the [granted Compute Engine quotas](#size-the-pool-to-the-granted-quotas).
Include **every** resource
your repository claims, including `tmpfs` and `tmpfs_inodes` when used. Capacities are aggregate pool
limits; `max_claim` limits one job. Set `"privileged": true` for a trusted Batch pool
that provides `userns`. Use `--account` for the executor identity and `--service-account`
for the runner identity. `--spot` opts into preemptible machines; a loss after the
command starts yields no verdict. See [Batch options](coordinator.md#gcp-batch-executor).

Without `--machine-type` Batch chooses an `e2` machine. To size each job's machine from a
family that suits Spot better, and to keep jobs moving when that family is out of stock or out
of quota, list families and machine types in the order to try them:

```json
"executor": [
  "agc", "overflow-gcp-batch",
  "--project", "my-overflow-project",
  "--region", "us-central1",
  "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
  "--service-account", "agcoord-overflow-runner@my-overflow-project.iam.gserviceaccount.com",
  "--spot",
  "--machine-family", "c3d-highcpu",
  "--machine-family", "n2d-highcpu",
  "--fallback-auto"
]
```

Each job gets the smallest `c3d-highcpu` machine type that holds its claims, then the smallest
`n2d-highcpu` one, then Batch's own choice. Two kinds of family need a check of your own first:
`t2a` machines are Arm, so they run only `arm64` images, and `n4`, `c4`, and `c4d` machines
boot only from Hyperdisk volumes, while the executor leaves the boot disk to Batch.
[Machine types and fallback](coordinator.md#gcp-batch-machine-types-and-fallback) lists the
families, the reasons for a fallback, and why the command still runs once.

#### Discrete VM shape catalogs for CSP placement (`agc overflow-gcp-batch shapes`)

Because each Batch job runs on its own ephemeral VM rather than sharing one host's RAM, an
aggregate `capacities.memory` sum across VMs is an artificial ceiling, while rounding a job's
claims up to a predefined VM size consumes the whole VM's vCPUs in Compute Engine quotas and
billing. Configure discrete `shapes` and per-family CPU quota buckets on the Batch pool so the
[constrained-placement CSP](placement_csp.md) models each VM size directly—without hand-typing
machine catalogs:

```bash
agc overflow-gcp-batch shapes \
  --machine-family c3d \
  --machine-family n2d-standard \
  --spot \
  --max-cpu 16 \
  --max-memory 64G
```

`shapes` prints a provider-neutral JSON array ready to paste into the pool's `"shapes"` key in
`config.json` (remember to omit `"max_claim"` when `"shapes"` is present, since each shape's
`"supply"` defines its per-job resource ceiling, and add any `tmpfs` / `tmpfs_inodes` supplies
if your repository claims enforced container scratch). Each shape entry maps:

- `"supply"` to `{"cpu": <vcpus>, "memory": <bytes>}`;
- `"consume"` to `{"cpu": <vcpus>, "family:<series>:cpu": <vcpus>, "jobs": 1}` (no cross-VM
  memory deduction); and
- `"cost"` to a deterministic relative selection weight (favoring `highcpu` < `standard` <
  `highmem` at a given vCPU count, smaller vCPU sizes over larger ones, and `--spot` discounts
  when `--spot` is passed).

Declare every `family:<series>:cpu` bucket referenced by `"consume"` in the pool's
`"capacities"` using that project's [granted family quotas](#scale-batch-quotas-manually):

```json
{
  "name": "cloud",
  "capacities": {
    "jobs": 8,
    "cpu": 32,
    "family:c3d:cpu": 16,
    "family:n2d:cpu": 16
  },
  "shapes": [
    {
      "name": "c3d-standard-8",
      "supply": {"cpu": 8, "memory": 34359738368},
      "consume": {"cpu": 8, "family:c3d:cpu": 8, "jobs": 1},
      "cost": 3.2
    },
    {
      "name": "n2d-standard-8",
      "supply": {"cpu": 8, "memory": 34359738368},
      "consume": {"cpu": 8, "family:n2d:cpu": 8, "jobs": 1},
      "cost": 2.72
    }
  ],
  "executor": [
    "agc", "overflow-gcp-batch",
    "--project", "my-overflow-project",
    "--region", "us-central1",
    "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
    "--service-account", "agcoord-overflow-runner@my-overflow-project.iam.gserviceaccount.com",
    "--spot",
    "--machine-family", "c3d",
    "--machine-family", "n2d-standard"
  ],
  "wait_threshold": 300,
  "max_runtime": 3600,
  "budget": {"cpu_hours_per_day": 100}
}
```

When the broker places a job on a discrete shape, it passes `AGCOORD_PLACEMENT_SHAPE=<name>` to
`agc overflow-gcp-batch`. The executor tries that exact machine type first, ahead of the
`--machine-family` / `--machine-type` fallbacks listed on its command line. If a zone stockout
or external family-quota shortage forces the executor to cancel the unstarted primary job and
launch a fallback machine type instead, the executor reports the actual launched shape back on
its stage callback (`--shape <launched>`) so the broker reconciles `placement_shape`, active
`family:<series>:cpu` and `cpu` bucket allocations, and `budget.cpu_hours_per_day` reservations
and final settlement to the VM that actually ran.

### Cloud Run

```json
{
  "name": "cloud-run",
  "capacities": {"jobs": 8, "cpu": 32, "memory": 137438953472, "tmpfs": 34359738368},
  "max_claim": {"cpu": 8, "memory": 34359738368},
  "executor": [
    "agc", "overflow-gcp-run",
    "--project", "my-overflow-project",
    "--region", "us-central1",
    "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
    "--service-account", "agcoord-overflow-runner@my-overflow-project.iam.gserviceaccount.com"
  ],
  "wait_threshold": 120,
  "max_runtime": 3600
}
```

Set aggregate capacities within the project's regional Cloud Run quotas and `max_claim`
within the supported per-job sizes.
The executor supports up to 8 CPUs and 32 GiB per job, matching the
[Cloud Run CPU and memory sizes](https://cloud.google.com/run/docs/configuring/jobs/cpu).
Enforced scratch is added to the memory claim when selecting a size, so their sum
must fit too; `max_claim.memory` alone does not reserve space for scratch.
Do not advertise `tmpfs_inodes`, process limits, executable scratch, or `userns` that
this executor cannot supply. A required unsupported binding returns exit 125; see the
[Cloud Run contract](coordinator.md#gcp-cloud-run-executor). The same local image tools
and `gcloud` identity are used as with Batch.

## Smoke-test and day-2 operation

On a managed host, follow the canonical
[drain, atomic mode-0600 edit, validation, resume, and restart procedure](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).
Merge fields into the existing configuration; do not regenerate it with
`agc host config --write --force`. On a user-mode broker use the
[same safe edit sequence](overflow_ssh.md#step-4-register-the-pool), letting the next
client start the broker after resume. For either mode, map `project_id` to `--project`,
`region` to `--region`, `registry` to `--registry`, and `runner_service_account` to
`--service-account`. Preserve other pools and local bindings.

From the prepared repository, using the `cloud` name in the Batch example:

```bash
agc run --label "cloud overflow smoke test" --overflow --runtime cloud \
  --resource cpu=1 --resource memory=1073741824 -- \
  python -c 'import os; print("cloud overflow ready", os.getcwd())'
```

Use `cloud-run` instead for the Cloud Run example. Account for additional repository
defaults when sizing the pool. Inspect the printed run ID with `agc show RUN_ID` and
`agc log RUN_ID`; `agc --json show RUN_ID` exposes `pool`, `overflow_stages`, and
`resource_receipt`. Expect `/workspace` and the selected pool. Cloud Logging output
can arrive later than local output. Confirm that the attempt's cloud job and run image
tag have been removed; the toolchain remains cached.

For daily operation, watch `agc --json list` for pool availability, budget exhaustion,
and capacity backoff. Read [overflow troubleshooting](troubleshooting.md) before
changing quotas or resetting a pool. When migrating projects, update the pool's executor
and any `CHECK_CACHE_URL`, validate one placed job and cache access, and only then
retire the old project. Rotate executor keys by creating and activating a replacement
before revoking the old key; updating the key file alone does not change `gcloud`'s copy.
