# Deploying to Azure (compliant, via `amplifier-online`)

This is a guide for deploying the Context Intelligence Server to Azure **the
compliant way**. It describes how to deploy using the **`amplifier-online`
bundle tooling** — you author a project manifest (`amplifier-online.yaml`) and run
`amplifier-online up`, which provisions the container app, its ingress, and the
supporting Azure resources for you.

It is a *how-to* guide, not a description of any existing deployment. All names,
IDs, addresses, and endpoints below are **placeholders** — substitute your own.
Never commit real secrets, object IDs, private addresses, or resource names to
this repo.

> **Two moving parts.** The **server** runs as an Azure Container App (deployed by
> `amplifier-online`). **Neo4j** runs separately on a **VM inside a private
> virtual network** (you provision this once). The server reaches Neo4j over
> private Bolt; Neo4j is never publicly exposed. Secrets flow through **Key
> Vault**, never through the manifest.

---

## Container base image policy (S360 / SCA compliance) — READ BEFORE TOUCHING THE Dockerfile

**Rule: the server image MUST be built on an approved Microsoft Container
Registry (MCR) Azure Linux base. Do not base any container we ship on Docker Hub
or any other non-approved registry.**

Current approved base (in `Dockerfile`):

```
mcr.microsoft.com/azurelinux/base/python:<tag>
```

### Why this is a hard requirement

This service is scanned by **S360** (Microsoft's security-compliance program)
using **Qualys SCA** (Software Composition Analysis). SCA flags, as security
findings that block compliance:

1. **Non-approved base images.** MCR Azure Linux images are continuously patched
   by Microsoft via a **fix-only feed**, so a build-time `tdnf update` clears
   reported CRITICAL/HIGH CVEs **without suppression/exception lists**. Docker
   Hub bases (e.g. a `python:*-slim`) have no patch SLA and cannot make that
   guarantee.
2. **The base should match the runtime OS.** This service targets **Azure Linux**
   nodes; keeping the base aligned to Azure Linux (and to the `amplifier-online`
   provisioner pattern) avoids drift.
3. **EOL packaging tools inherited from the base.** `pip` / `setuptools` /
   `wheel` shipped in a base as OS packages carry CVEs and get flagged.

### The remediation pattern established by PR #50 — preserve it

This policy and the current `Dockerfile` were set by
**PR #50 — "fix(docker): adopt Azure Linux base + remove EOL packaging tools to
clear S360 SCA findings"** (@payneio, merged):
https://github.com/microsoft/amplifier-context-intelligence/pull/50

It cleared four Qualys findings: `CVE-2026-6357` and `CVE-2025-8869` (pip),
`CVE-2026-24049` (wheel), `CVE-2026-23949` (jaraco.context, via setuptools).

Preserve these load-bearing steps when editing the `Dockerfile`:

- **Remove the EOL `pip`/`setuptools`/`wheel` OS rpms outright** (this app builds
  with hatchling and imports none of them at runtime), then reinstall **only a
  patched `setuptools`** (some transitive deps still import `pkg_resources`).
  An in-place `pip install --upgrade` does **not** clear the findings: the
  rpm-installed `dist-info` has no `RECORD`, so the old metadata is left orphaned
  next to the new, and the scanner keys on that `dist-info/METADATA`.
- **Run `tdnf update` at build time** so the image captures the latest fix-only
  patches before it is pushed.

The image build/run is exercised by `tests/integration/test_docker_image.py`.

### The image is built on the approved base, then imported and deployed by `amplifier-online`

You do **not** push to a project ACR. Amplifier Online uses **one shared platform
registry** (`amplifieronlinecr`, admin disabled) that **no account can push to** —
a manual `docker push` / `az acr build` against it returns `UNAUTHORIZED`. Instead,
image delivery is **push-to-deploy**:

1. `amplifier-online cicd create` enrolls this repo and writes a GitHub Actions
   workflow.
2. On `git push`, CI builds the image from this repo's `Dockerfile` (approved base,
   above) and pushes it to **your GitHub repo's `ghcr.io`**.
3. The Amplifier Online **provisioner imports `ghcr.io → amplifieronlinecr`** and
   creates a new Container Apps revision. Existing stateful deployments require
   the [non-overlapping upgrade handoff](#611-to-613-upgrade-and-rollback-boundary);
   image delivery is not proof that overlapping revisions are safe.

So the `services.<name>.image` value in `amplifier-online.yaml`
(`amplifieronlinecr.azurecr.io/...`) is a **destination the provisioner writes to,
not a registry you push to**. There is no hand-rolled `az containerapp create`;
`amplifier-online` owns provisioning, and the CI pipeline owns image build + import.

### Do NOT create new containers on non-approved bases

This is why **Neo4j is not shipped as a container image** in this repo — a
`neo4j:*-community` Docker Hub base would fail S360. Neo4j runs on a VM built from
an **approved Azure VM image** (see the Neo4j section). Any future container we
build must use an approved MCR Azure Linux base and follow the remediation
pattern above.

---

## Prerequisites

Have these in place before you deploy:

**Tooling (local):**

- **Azure CLI** (`az`), logged in to the target tenant/subscription:
  ```bash
  az login
  az account set --subscription "<your-subscription>"
  ```
- **`amplifier-online` CLI** (the deployment tooling this guide uses). Verify it
  is installed and authenticated to the same subscription.
- **GitHub CLI (`gh`)**, authenticated to the repo — `amplifier-online cicd create`
  uses it to enrol the repo and set the deploy workflow's variables. Image build +
  push happens **in CI** (to `ghcr.io`); you do **not** build/push locally.
- `jq` and `curl` (used by the identity-seed step).

**Azure resources / access:**

- A **subscription** and **resource group** you can deploy into.
- **No project ACR to create.** Images live in the **shared platform registry**
  (`amplifieronlinecr`), which the provisioner writes to via a `ghcr.io → ACR`
  import — you never push to it (see the image-policy section).
- **No hand-rolled VNet/subnet/NSG.** The `web-app-aca` app runs in the shared
  platform VNet; the Neo4j VM is a separate **`vm`-stack** Amplifier Online project
  that owns its own private subnet placement and NSG (see Step 2).
- A **Key Vault** for secrets (Neo4j credentials, any static keys), and a
  **managed identity** the container app can use to read those secrets.
- **Entra (Azure AD) app registration** for the server's JWT auth (if deploying
  in `entra` mode) — a client (app) ID, the tenant ID, and any App Roles you
  gate on.
- Rights to register providers the first time:
  ```bash
  az provider register --namespace Microsoft.App
  az provider register --namespace Microsoft.OperationalInsights
  ```

**Compliance gate:** the server image must be built on the **approved MCR Azure
Linux base** (see the policy section above) before it is pushed and deployed.

---

## Step 1 — Enrol the repo for push-to-deploy (CI builds the approved-base image)

You do **not** build or push the image by hand. Amplifier Online delivers images
**push-to-deploy**: enrol the repo once, then every `git push` builds the image on
the approved base in CI and hands it to the provisioner to import into the shared
platform registry.

```bash
# One-time: generate the GitHub Actions workflow + enrol the repo.
# Preview first (writes nothing), then create for real:
amplifier-online cicd create --dry-run
amplifier-online cicd create
```

`cicd create` writes `.github/workflows/api-build-deploy.yaml` and sets the repo
variables the deploy job needs (`AO_PROVISIONER_URL`, `AO_PROVISIONER_AUDIENCE`,
`AO_PROJECT_NAME`, and the Entra IDs). Commit the workflow and push:

```bash
git add .github/workflows/ && git commit -m "ci: add amplifier-online deploy workflow"
git push        # CI builds from this repo's Dockerfile (approved base) → ghcr.io,
                # then the provisioner imports ghcr.io → amplifieronlinecr and creates a revision
```

What happens on each push:

1. **Build job** builds the image from this repo's `Dockerfile` (approved MCR Azure
   Linux base) and pushes it to **`ghcr.io/<owner>/<repo>-api:<sha>`**.
2. Compliance is enforced **in CI, before the image is imported**: a Trivy scan
   (fails on CRITICAL/HIGH), an SBOM, and a build-provenance attestation — layered
   on top of the approved `FROM` base in the Dockerfile.
3. **Deploy job** authenticates to the provisioner with a GitHub **OIDC** token (no
   stored Azure secret); the provisioner **imports `ghcr.io → amplifieronlinecr`**
   and creates a new Container Apps revision. Gate production replacement through
   the [upgrade handoff](#611-to-613-upgrade-and-rollback-boundary), not a default
   overlapping rollout against shared state.

> **There is no manual push path.** The shared platform registry
> (`amplifieronlinecr`) has ACR admin disabled and grants **no** push access — a
> `docker push` / `az acr build` against it returns `UNAUTHORIZED`. The
> `amplifieronlinecr.azurecr.io/...` value in the manifest is the **destination the
> provisioner writes to**, never a registry you push to. The only registry you push
> to (via CI) is your repo's `ghcr.io`.

Check status after a push:

```bash
amplifier-online status
```

---

## Step 2 — Provision Neo4j as a second `vm`-stack Amplifier Online project

Neo4j is **not** a hand-rolled VM and **not** a container. Amplifier Online has a
first-class **`vm` stack** whose canonical example is exactly this: a private Neo4j
VM. Run Neo4j as its **own Amplifier Online project** — a second
`amplifier-online.yaml` (in its own directory/repo) with `stack: vm`, deployed with
its own `amplifier-online up`. This keeps the whole system "compliant, via
`amplifier-online`": the stack inherits the approved VM base image and private
networking instead of re-deriving them.

> **Do NOT hand-roll VNet / subnet / NSG / public-IP / data-disk Bicep.** The `vm`
> stack owns all of it (see the table below). Your job is the manifest + a
> cloud-init file.

### 2a. What the `vm` stack owns (stop re-deriving it)

| You used to hand-roll | The `vm` stack gives you |
|---|---|
| VNet + subnet placement | VM placed in the shared platform VNet's `vms` subnet automatically |
| Approved OS base image | Defaults to **Ubuntu 24.04 LTS** (approved); override via `vm.image` |
| NSG + inbound rules | **Default-deny** NSG; you declare only `ports` + `source` |
| Public-IP hardening | **No public IP** at all — private-only by construction |
| Persistent data disk | `data_disk_gib` disk, preserved across idempotent `up` re-runs |
| First-boot provisioning | `cloud_init` inlined + executed on first boot |
| SSH exposure | Key-only auth, no public SSH — operate via `az vm run-command` |

### 2b. Author the `vm` manifest

Scaffold it with `amplifier-online init --stack vm` (writes the `vm:` block), then
fill it in. This is a **worked `vm`-stack example**, not approved retained-disk
or VMSS Flex attachment wiring. `data_disk_gib` creates **new blank storage**;
it does not attach an initialized disk and cannot satisfy Step 2c. Use the
owner-approved retained-disk attachment path before first boot; no existing-disk
or VMSS manifest field is established here. For Step 2c, explicitly select
**Ubuntu 22.04 LTS Gen2**; the stack's default Ubuntu 24.04 is not tested here.

```yaml
name: context-intelligence-neo4j
stack: vm

vm:
  size: Standard_E8s_v5            # memory-optimized (E-series) — sized for the graph
  admin_username: azureuser
  ssh_public_key: "ssh-ed25519 AAAA..."   # PUBLIC half only; key auth, no passwords
  cloud_init: ./your-first-boot.yaml        # deployment-specific; not the Step 2c template
  data_disk_gib: 256                       # NEW blank disk, not initialized-disk attachment
  static_private_ip: 10.100.4.4            # fixes the Bolt endpoint the web app hard-codes
  ports:
    - port: 7687                           # Neo4j Bolt — the ONLY inbound rule
      protocol: Tcp
      source: cae-infra                    # the CAE app-egress subnet (where the ACA app calls from)
```

> **As-built (production, verified 2026-08-26).** The live Neo4j VM
> `context-intelligence-neo4j` (RG `AO-NEO4J-RG`, westus2) runs
> **`Standard_E8s_v5`** (8 vCPU / 64 GB), **Ubuntu 22.04 LTS gen2**, private IP
> `10.100.4.4`. The graph is on an **attached 256 GiB Premium_LRS data disk**
> (LUN 0); the OS disk is a separate 30 GiB StandardSSD_LRS. Both disks are
> `deleteOption: Detach`, so they survive VM deletion. (The `vm` stack's default
> base image is Ubuntu 24.04 LTS; this VM predates that default and is pinned to
> 22.04 — override via `vm.image` only on a deliberate rebuild.)

- **`static_private_ip`** must be a free address in the `vms` subnet
  (`10.100.4.0/24`); set it precisely because the web app's `NEO4J_URL` hard-codes
  `bolt://10.100.4.4:7687`. Neo4j Browser (7474) is **not** exposed — do not add it.
- Bring Neo4j up **before** the web app. Do not run this example unless you
  have a separate, approved first-boot configuration for the disk you are using.

### 2c. Retained-disk Neo4j + APOC + GDS rebuild

Use only [`deployment/neo4j/vmss-cloud-init.yaml`](../deployment/neo4j/vmss-cloud-init.yaml).
It reconstructs the OS around an **already initialized** data disk on
**Ubuntu 22.04 LTS Gen2**. It never formats or initializes a disk, migrates
plugins/ownership, reads Key Vault, or sets/resets credentials. Existing users
and credentials remain in the retained `system` database.

**Required layout:** whole-disk ext4 mounted by filesystem UUID at
`/mnt/neo4j-data`, with Neo4j data **at the mount root**, not a nested `data/`.
Before package installation the template requires nonempty `neostore` metadata
files in both `databases/neo4j` and `databases/system`, the `transactions/neo4j`
directory and a nonempty `server_id` beneath that root, the Neo4j UID/GID
**113:122**, and ownership **113:122** on `databases/neo4j`. These are presence
checks, not a database integrity check. Investigate incompatible storage; do
not repair it with an ownership migration or an empty-store fallback.

The template gates only the `neo4j` systemd unit, installs **Java 21** and pinned
**Neo4j Community `1:5.26.27`**, and reconstructs configuration and plugins on
the **OS disk**. APOC Core **5.26.27** comes from the package; GDS **2.13.11**
is downloaded from the pinned source. Both JARs are SHA-256 checked before
installation in `/var/lib/neo4j/plugins`; no retained-plugin preparation is
needed. Provisioning validates the installed configuration before marking Neo4j
ready. On later boots the unit still requires the mount, readiness marker and
both nonempty metadata files, not a Key Vault/auth startup dependency. Other
services' startup and package policies are unchanged.

#### Rehearse recovery before a production rebuild

1. Restore the **latest approved recovery snapshot** to a **new writable data
   disk**. Keep the snapshot independent; disk detach/reuse is not backup.
   A snapshot taken while Neo4j is running is crash-consistent, not a verified
   database restore.
   Attach the restored disk at **LUN 0 before first boot** of the fresh OS.
   Rehearse in an approved **private isolated** environment with no production
   clients or writers. Never attach, detach, remount or write the live disk for
   this test; use only the restored copy.
2. In a private deployment directory **outside Git**, copy the template to
   `vmss-cloud-init.local.yaml` and replace **only these two nonsecret placeholders**:

   | Placeholder | Privately verified input |
   |---|---|
   | `__NEO4J_DATA_FILESYSTEM_UUID__` | Filesystem UUID of the attached restored disk |
   | `__NEO4J_BOLT_ADVERTISED_ADDRESS__` | Isolated test Bolt address as `host:port` |

   Leave no unresolved placeholders. Keep filled inputs/rendered YAML private;
   never put passwords or other secret values in customData or Git. Validate the
   template offline from the repository root:

   ```bash
   cloud-init schema --config-file deployment/neo4j/vmss-cloud-init.yaml
   ```

   Also run `cloud-init schema --config-file` against the private rendered file.
   Schema success is not guest execution or deployment acceptance.
3. Use the owner-approved **VMSS Flex model/customData and disk-attachment path**,
   not the blank-disk worked example in Step 2b. Confirm the selected image and
   restored disk identity/UUID before first boot. Configure the Application
   Health extension on the scale set and VM to probe Bolt over **TCP port
   7687**. The local HTTP check on port 7474 is for cloud-init and guest
   diagnostics only: the Neo4j discovery response does not provide Application
   Health v2 state. Neither probe verifies authentication. Do not combine
   `AutomaticByPlatform` patch mode with automatic OS image upgrades.
   Before enabling automatic upgrades, confirm the pinned package and plugin
   sources remain available and the pinned apt signing key will still be valid
   for the rollout window. Review any key rotation; never bypass verification.
4. On the isolated guest, check completion and the actual mount/source:

   ```bash
   sudo cloud-init status --wait --long
   findmnt --mountpoint /mnt/neo4j-data -o TARGET,SOURCE,FSTYPE,UUID
   lsblk -f
   sudo systemctl is-active neo4j
   curl --fail --silent --show-error http://127.0.0.1:7474/ >/dev/null
   ```

   Require successful cloud-init completion, the approved restored disk as the
   ext4 mount source with the expected UUID, and the expected store paths/owner
   above. Separately authenticate using the existing credential through an
   approved local secret-delivery method (for example, an interactive
   `cypher-shell` password prompt, never a password argument). Verify a query
   such as `RETURN 1;`, expected retained graph data and the `system` store, then
   `RETURN apoc.version();` and `RETURN gds.version();` against the pinned versions.
   Check that the installed `/etc/neo4j/neo4j.conf` contains exactly one
   `internal.dbms.cypher_ip_blocklist=0.0.0.0/0,::/0` entry and that
   `neo4j-admin server validate-config` passes for that configuration. This is
   Neo4j's URL-loading control, not a VM-wide egress restriction. Revalidate the
   internal setting when changing the Neo4j version pin.
   Exercise an APOC function and a GDS algorithm on disposable test data separately;
   HTTP availability alone proves none of these.

**Evidence boundary:** The November 24 first-boot and manual-reimage rehearsal on
a copied disk with Ubuntu 22.04 LTS Gen2 predates the URL blocklist and the
current startup and retained-store guards. Rehearse the current template on a
restored copy before production cutover or automatic rolling OS image upgrades.
Neither configuration validation nor the earlier rehearsal establishes
production or compliance acceptance.

#### Separate one-time greenfield workflow — not implemented

A genuinely new/empty disk needs a **separate initializer**, not this retained
startup template. Restoring a snapshot is recovery, not greenfield initialization.
There must never be an automatic initialization fallback for a missing mount or
store. The follow-up implementation must:

- Require **explicit greenfield opt-in** and separately verify the intended disk
  identity and blankness; a missing mount is never evidence of a blank disk.
  Block package auto-start, mount the verified target, and configure Neo4j's
  store on that mounted target before any first start. Never reformat or
  reinitialize a disk on a retry after a partial bootstrap.
- Use a **narrowly scoped deployment managed identity** to read the
  **pre-provisioned Key Vault password only at bootstrap**. Set the native
  **`neo4j`** user's initial password **before first start** using Neo4j 5
  [`neo4j-admin dbms set-initial-password`](https://neo4j.com/docs/operations-manual/5/configuration/set-initial-password/),
  never reset retained auth. Remove the initializer's secret access after
  acceptance if it is no longer needed.
- Validate local secret delivery, **including process-argument exposure**, before
  implementing it; do not assume the CLI supports stdin. Never place raw secret
  values in customData, Git, files, logs or shell tracing. Retrieval/setup failure
  must leave Neo4j stopped, with no default-credential fallback.
- Test an isolated blank disk and refusal for nonempty/wrong disks and an
  unusable secret. Verify authentication and **both `neo4j` and `system` stores**
  before handing the initialized disk to the retained path.

### 2d. How the web app reaches it

The `web-app-aca` project (Steps 1, 4) reaches Neo4j over **private IP on the shared
platform VNet**: the ACA container's egress comes from the `cae-infra` subnet, the
VM's NSG allows `7687` from `cae-infra`, so the app connects to
`bolt://10.100.4.4:7687` directly — no DNS, no public exposure. The private IP is a
**coordinate, not a secret** (reachability is already gated by the NSG + no-public-IP
posture), which is why it sits in plaintext in the web-app manifest while the Neo4j
**credentials** are Key Vault secretRefs (Step 3). Do not move the IP into Key Vault.

---

## Step 3 — Secrets: Key Vault + the declarative-deploy rule

> **Read this first — it is the load-bearing rule.** `amplifier-online up` is
> **declarative**: it rewrites the container's **entire env list** from the
> manifest (+ auto-injected vars) on **every** deploy. Anything you set on the app
> out of band with `az ... --set-env-vars` is **wiped on the next `up`**. Because
> the server's Neo4j access-mode validators **fail loud**, a wiped env then makes
> the server **refuse to boot**. So split responsibilities precisely:
>
> - **Non-secret env leaves** (URLs, usernames, access modes) → **in the manifest
>   `env:` block** (Step 4). They survive every `up`.
> - **Secret values** → **Key Vault**, exposed as **Container Apps secrets**
>   (these persist on the app resource), and referenced by env via `secretref:`.
> - **The env→secretref mapping** is the *only* out-of-band piece, and it **must be
>   re-applied after every `amplifier-online up`** (fold it into `deploy.sh`).
> - **Never** put a `secretref:`/`keyvaultref:` string in the manifest — it ships
>   **verbatim** (no expansion) and would land as a literal string, not a resolved
>   reference.

**3a — Store secrets in Key Vault.**

```bash
az keyvault secret set --vault-name <your-key-vault> \
  --name context-intelligence-neo4j-password --value "<neo4j-password>"
```

**3b — Grant the app's managed identity read access BEFORE referencing** (or the
new revision can't pull the secret and won't go healthy):

```bash
# RBAC-authorization vault (recommended): assign the built-in role
az role assignment create \
  --assignee <app-managed-identity-principal-id> \
  --role "Key Vault Secrets User" \
  --scope <key-vault-resource-id>

# Access-policy vault (legacy model): grant get + list instead
# az keyvault set-policy --name <your-key-vault> \
#   --object-id <app-managed-identity-principal-id> --secret-permissions get list
```

**3c — Create the Container Apps secret as a Key Vault reference** bound to the
identity. These secrets persist on the app across `up`:

```bash
az containerapp secret set -n <container-app-name> -g <resource-group> \
  --secrets \
    neo4j-password=keyvaultref:https://<your-key-vault>.vault.azure.net/secrets/context-intelligence-neo4j-password,identityref:<app-managed-identity-resource-id>
```

- **User-assigned identity:** `identityref:<managed-identity-resource-id>` (as above).
- **System-assigned identity:** use the literal `identityref:system`.
- **Omit the secret version** (`.../secrets/<name>`, no trailing version) so
  Container Apps re-resolves it periodically and **rotated passwords are picked
  up automatically** (~30 min). Pinning a version freezes the value.

**3d — Map env → secret (RE-APPLY AFTER EVERY `up`).** `az containerapp update
--set-env-vars` creates a **new revision**. Even single-revision mode is not
evidence of a non-overlapping writer handoff. On an existing deployment, include
this revision change in the approved [upgrade handoff](#611-to-613-upgrade-and-rollback-boundary):

```bash
az containerapp update -n <container-app-name> -g <resource-group> \
  --set-env-vars \
    AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J_PASSWORD=secretref:neo4j-password
```

Non-secret leaves (`NEO4J_URL`, `NEO4J_USER`) live in the **manifest** (Step 4),
not here. Never place secret values as plaintext env vars, and never commit them.

### The two Neo4j clients (admin/write and cypher_query/read)

The server has two internal Neo4j clients — a write/admin client and a read client
for the `/cypher` endpoint. There are two ways to configure them:

- **Flat config (Step 3, above):** one URL / user / password that the server fans
  out to *both* clients. Simplest, and it is what the **current setup uses**.
- **Structured config:** the `neo4j` field with `admin` and `cypher_query`
  sub-clients, each `{url, username, password, access_mode}`, read via the nested
  delimiter `__`. Use this when you want the two clients to have **different
  credentials** — which requires Neo4j **Enterprise** (see below).

> **Current setup: Neo4j Community → ONE account, shared by both clients.**
> Neo4j **Community Edition does not support multiple users or role-based access
> control** — there is a single account (`neo4j`). So admin and read use the
> **same username and password**, and **Key Vault holds exactly one pair**
> (`context-intelligence-neo4j-user` + `context-intelligence-neo4j-password`).
> There is no separate read-only account to store or wire. On Community the
> flat config (Step 3) is the correct choice — nothing further to do here.

**If you configure the structured block anyway on Community**, both clients point
at the **same** account (same username, same password secret) and differ only by
`access_mode`:

```yaml
# manifest env: — non-secret leaves (survive every `up`). Same user, same URL.
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__ADMIN__URL,             value: "bolt://<neo4j-private-address>:7687" }
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__ADMIN__USERNAME,        value: "neo4j" }
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__ADMIN__ACCESS_MODE,     value: "WRITE" }
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__CYPHER_QUERY__URL,      value: "bolt://<neo4j-private-address>:7687" }
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__CYPHER_QUERY__USERNAME, value: "neo4j" }
- { name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__CYPHER_QUERY__ACCESS_MODE, value: "READ" }
```

```bash
# Both password leaves reference the SAME Key Vault secret (one account).
# RE-APPLY after every `up` (fold into deploy.sh):
az containerapp update -n <container-app-name> -g <resource-group> \
  --set-env-vars \
    AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__ADMIN__PASSWORD=secretref:neo4j-password \
    AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__CYPHER_QUERY__PASSWORD=secretref:neo4j-password
```

> **Hard rules (fail-loud at startup):** `admin.access_mode` MUST be `WRITE` and
> `cypher_query.access_mode` MUST be `READ` — the field defaults to `WRITE`, so
> the read client's `READ` **must be set explicitly** or the server refuses to
> boot. Do NOT mix flat `NEO4J_*` keys with structured `NEO4J__*` keys — pick one
> shape. On Community, the structured block buys you **nothing** over the flat
> config (same single account), so prefer the flat config there.

**Least-privilege read account — Neo4j Enterprise only.** Genuinely separating the
read client onto a read-only account needs **Enterprise** (multi-user + RBAC).
There, create a reader account and give the `cypher_query` client its **own**
credential (a second Key Vault secret + secretRef):

```cypher
-- Enterprise only
CREATE USER readonly SET PASSWORD '<read-only-account-password>' CHANGE NOT REQUIRED;
GRANT ROLE reader TO readonly;
```

> **`ACCESS_MODE=READ` is not a security boundary.** It marks the driver session
> read-intent (a routing hint); it does **not** prevent writes. On Community —
> where both clients share the one full-privilege account — `READ` provides **no**
> write protection at all. Real read-only isolation comes only from an Enterprise
> `reader`-role account.

**To require the structured block** (reject a silent fall-back to the flat single
account in a deployed profile), also set:

```
AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J_REQUIRE_EXPLICIT_CLIENTS=true
```

With that flag on, the server refuses to start unless both `admin` and
`cypher_query` are explicitly configured — a good guardrail for production so a
missing structured block can't silently degrade to one shared account.

---

## Step 4 — Author `amplifier-online.yaml`

Describe the deployment in the project manifest. Keep only **non-secret** values
here; the Neo4j URL is a **private address**, and credentials come from Key Vault
(Step 3). Sketch (placeholders):

```yaml
name: context-intelligence
stack: web-app-aca            # public ingress + APIM front when auth.expose: true

auth:
  api_app_id: "<entra-app-client-id>"
  expose: true                # provision the public edge (ingress + APIM gateway)

services:
  api:
    image: amplifieronlinecr.azurecr.io/context-intelligence-server:<version>  # shared platform ACR — the provisioner's import destination, NOT a push target
    port: 8000                # matches EXPOSE 8000 in the Dockerfile

    volume:                   # persistent /data (identity store, queues, blobs, logs)
      mount_path: /data
      size_gib: 16

    env:
      # Force Entra auth (server DEFAULTS to static — must override)
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_AUTH_MODE
        value: entra
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_AZURE_CLIENT_ID
        value: "<entra-app-client-id>"
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_AZURE_TENANT_ID
        value: "<entra-tenant-id>"
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_ENTRA_ADMIN_ROLE
        value: IdentityAdmin

      # Durable /data paths (must live on the mounted volume)
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_QUEUES_PATH
        value: /data/queues
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_BLOB_PATH
        value: /data/blobs
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_LOG_PATH
        value: /data/logs/server.jsonl
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_ENTRA_IDENTITIES_STORE_PATH
        value: /data/identity/entra-identities.json

      # Neo4j over private Bolt (credentials are wired from Key Vault, Step 3)
      - name: AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J_URL
        value: bolt://<neo4j-private-address>:7687
```

> The manifest is committed; **it must contain no secrets and no PII**. The
> `entra_identities` map (Entra object IDs → handles) is PII — it is seeded over
> the admin API after `up` (see "Seeding the identity map"), never committed.

---

## Step 5 — Deploy with `amplifier-online up`

Provision from the manifest. For an **existing stateful deployment**, complete
the [upgrade handoff](#611-to-613-upgrade-and-rollback-boundary) first; the command
below is not permission to overlap old and new writers:

```bash
amplifier-online up
```

Then wire the Key Vault secret references (Step 3) and — on a fresh `/data` in
Entra mode — seed the identity map (below). The repo-root `deploy.sh` runs
`amplifier-online up` and the identity seed together:

```bash
./deploy.sh                 # = amplifier-online up  +  seed (idempotent)
./deploy.sh --no-seed       # deploy only, skip the seed step
```

---

## Deploying with Entra auth

To run the server in **Microsoft Entra** mode (`auth_mode=entra`) instead of
static keys, supply the entra settings via manifest env / Key Vault. The full
model is in [entra-auth-setup.md](entra-auth-setup.md); the deployment-relevant
variables are:

| Env var (`AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_` + …) | Required? | Purpose |
|---|---|---|
| `AUTH_MODE=entra` | yes | Select the Entra resolver |
| `AZURE_CLIENT_ID` | yes | App Registration (client) GUID |
| `AZURE_TENANT_ID` | yes | Azure AD tenant GUID |
| `ENTRA_IDENTITIES` (JSON) | yes | `oid → {id}` map for the **user (delegated)** path (**PII** — seed via admin API, do not commit) |
| `SERVICE_IDENTITIES` (JSON) | no | First-boot seed for **service** principals into the same shared identity store `entra_identities` uses — not itself an auth gate, but an unmapped role-bearing service now gets **403**; may be empty, and identities can be onboarded/removed later via `/admin/identities`, no redeploy |
| `SERVICE_DATA_ROLE` | no | App Role granting service write+read (default `Contributor`) |
| `READER_ROLE` | no | App Role granting service read-only (default `Reader`) |

> **Note: `SERVICE_IDENTITIES` seeds only on first boot.** The `service_identities`
> config seeds the shared identity store on **first boot only**. Once the store file
> (`/data/identity/entra-identities.json`) exists, config changes to `service_identities`
> have no effect. The server logs a **WARNING** at startup naming any `service_identities`
> oids being ignored for this reason, and points the operator at `PUT /admin/identities/{oid}`
> instead for runtime onboarding (no redeploy needed).

> **Operator note — service callers must use Managed Identity or federated OIDC,
> not client secrets.** In a locked-down tenant, the service path (app-only tokens
> authorized by an Entra App Role) should be driven by a **Managed Identity** or a
> **federated-OIDC** workload credential. Avoid client secrets / certificates:
> they are long-lived bearer credentials that tenant policy typically forbids and
> that are easy to leak from a container. Assign the `Contributor` (or `Reader`)
> App Role to the caller's service principal in Entra; that assignment is the
> authorization — see
> [identity-management.md → service callers](identity-management.md#service-callers-entra-app-tokens).

### Seeding the identity map on a FRESH `/data` (DR / first boot)

The `ENTRA_IDENTITIES` map (oid → `{id}`) is **PII and is never committed** to this
repo or the deployment manifest. In steady state you don't re-seed it: after first
boot the map is authoritative in the durable `/data` volume
(`entra_identities_store_path`, e.g. `/data/identity/entra-identities.json`), and a
routine redeploy (including `amplifier-online up`) leaves that volume untouched.

Because `amplifier-online up` ships the manifest **verbatim** (no `${VAR}`, shell,
file, or secret expansion), the map cannot be supplied through `up` itself. It is
applied over the runtime admin API right after `up`. An empty `entra_identities`
map is a fail-closed startup error, so this onboarding is required before the
server will serve on a fresh volume. Once `/data` is populated it is authoritative,
so re-running the seed is a harmless idempotent no-op.

```bash
# 1. One-time: create the uncommitted seed file from the example, then edit it to
#    hold the real  "<oid>": {"id":"<github-handle>"}  entries. It is git-ignored.
cp scripts/entra-identities.example.json scripts/entra-identities.local.json

# 2. az login as an IdentityAdmin, point at the server + app-reg audience, deploy:
az login                                                    # IdentityAdmin identity
export SERVER_URL="https://<your-server-fqdn-or-apim-gateway>"
export AUTH_RESOURCE="api://<entra-app-client-id>"
export SEED_FILE="scripts/entra-identities.local.json"
./deploy.sh                 # = amplifier-online up  +  seed (idempotent)
```

**Seeder alone.** `deploy.sh` calls `scripts/seed-entra-identities.sh`, which you
can also run directly (e.g. to re-seed without redeploying). It reads the same
uncommitted local file and applies it over `PUT /admin/identities/{oid}`:

```bash
./scripts/seed-entra-identities.sh --check   # dry run — shows what it WOULD PUT
./scripts/seed-entra-identities.sh           # apply + verify all oids present
```

The seeder fails loud if the seed file is missing/empty (it will not "seed
nothing"), is idempotent (re-adding an existing mapping is a `200` no-op), and
verifies every oid is present in the live map afterward. See
[identity-management.md](identity-management.md) for the admin API details.

---

## TLS and connecting the Amplifier bundle

Azure Container Apps issues and renews TLS automatically — the container serves
plain HTTP on port 8000 and Azure terminates HTTPS at the platform edge. With
`auth.expose: true` the public edge is an APIM gateway in front of the app.

Point the Amplifier hook at the server's HTTPS endpoint:

```yaml
overrides:
  hook-context-intelligence:
    config:
      context_intelligence_server_url: "https://<your-server-fqdn-or-apim-gateway>"
      # In Entra mode, the hook presents an Entra bearer token (no static key).
```

---

## Azure scheduled blob retention — explicit opt-in

The release provides the online retention API and a **one-shot client**,
`blobs prune-scheduled`. It does **not** install cron, enable an automatic 60-day
policy, or obtain/refresh Azure credentials. The setup below consists of
**operator actions requiring approval**, not actions performed by deployment or
by reading this guide.

For a **manual preview or apply**, use the [online operator procedure](service-setup.md#online-keep-ingestion-available).
Manual and scheduled requests use the same server API and persistent blob root;
a manual request does not require a scheduled job or job identity.

### 1. Check the server storage prerequisites

Pruning uses the existing API; leave ingestion running. This deployment uses
one API instance for the blob root, a deployment setting rather than a per-run
check. The scheduled command only calls the API; it does not mount the share or
write retention files. The storage/platform owner verifies the persistent mount
before first apply and after storage changes. A successful blob write or preview
alone does not prove deletion compatibility.

#### Why ingestion can write blobs but retention can refuse the same share

| Path | Who may call it | What the API process does on `/data` |
| --- | --- | --- |
| `POST /events` | A caller with data-write access to the workspace | Appends the event to the durable queue before returning `202`. The drainer later checks existing expiry records, then writes, syncs and renames a temporary payload under `/data/blobs/<session>/blobs/`. It does not create a retention checkpoint. |
| `POST /admin/blobs/prune` (preview) | A server admin | Before scanning or returning a job ID, writes a private checkpoint under `/data/blobs/.ci-blob-retention/`. Preview does not delete payloads. A separately confirmed apply records expiry in `expiry.sqlite3` **before** deleting a payload, so replay cannot recreate it. |

Ordinary writes do not create a missing expiry directory, but once it exists
they must be able to check it. That is how a failed first preview on an older
build could affect later writes even though no job ID was returned.

The HTTP credentials authorize different operations; they do not become
filesystem credentials. Both paths run as the **same API process UID** through
the same Azure Files SMB mount, not the Azure Blob Storage API. Granting the
caller more Azure RBAC or making the share generally writable does not satisfy
the private-directory check. A successful payload write proves neither that
check nor that an apply is safe.

**What the storage/platform owner must provide before enabling retention:**

1. On the **same persistent share**, the API UID can traverse and write the
   blob root and create a private metadata directory. Inside the container,
   `.ci-blob-retention` must be owned by the process's effective UID and have
   **no group or other permission bits** (`0700` is the requested directory
   mode; `0600` is the requested checkpoint file mode). Metadata entries must
   be service-owned regular files with one link, not symlinks. The backing
   access controls must also prevent other share clients from modifying or
   replacing this state; showing private mode bits to one client is not enough.
2. A no-follow lookup of the directory and the open descriptor must identify
   the same object (`st_dev`, `st_ino`). The mount must support advisory locks,
   atomic rename/replace, file **and directory** `fsync`, and SQLite locking
   and rollback-journal durability. Preserve the ledger across remounts.

In `amplifier-online.yaml`, `services.api.volume.mount_options` sets
`dir_mode=0700,file_mode=0600` for the entire `/data` SMB mount. These options
set the mode bits the API sees; they do not set the owning UID, change share
access controls, or guarantee stable file identity. Verify the requirements
above on equivalent disposable storage using the API UID. Keep retention paused
if they are not met. After a production remount, verify a **new** blob writes
and reads back before resuming pruning; quiet logs alone do not prove a write.

#### Recovering from a busy lock or inaccessible retention metadata

Pause new retention requests. Do **not** delete, rename or recreate the lock,
metadata directory, ledger or journals. A refused preview
with no job ID can still have left a directory on older builds. Rolling back
the image does not roll back the share; even 6.13.0 checks it during startup.
Use the server error, not the mere presence of a file, to choose the next step:

- **First preview POST refused:** On 6.13.2, a `503` caused by a metadata guard
  or access denial during admission logs `retention_preview_refused`. Its `step`
  distinguishes reading the last confirmed checkpoint from writing the first
  preview checkpoint. Look for the reported owner, permission bits, file
  identity, or filesystem `errno`; don't infer which check failed from `503`
  alone. Use authenticated `GET /admin/blobs/prune` to check current job state.
  If that returns `404 No matching current blob-prune job`, there is no current
  job to resume. **`/recover` retries an eligible startup read, not a refused
  preview POST.** Keep retention paused; don't start another preview to test
  the repair. Verify a new blob write and readback separately.
- **Preview scan reports `failed`/`scan`, especially if checkpoint I/O also failed:**
  `phase=scan` alone does not identify whether scanning failed or saving its final
  state failed. On builds containing bounded checkpoint retries, a transient
  `EAGAIN`/`EWOULDBLOCK` logs `retention_checkpoint_io_retry`; an exhausted or
  non-retryable write logs `retention_checkpoint_io_failed` with a fixed step,
  exception class and numeric `errno`. The paired
  `retention_preview_checkpoint_failed` record distinguishes the pre-save
  outcome (`pre_checkpoint_state`, `pre_checkpoint_error`, and
  `pre_checkpoint_errno`) from the final checkpoint error. These records contain
  no path or raw exception text. A failed checkpoint does not publish `ready`
  or authorize deletion. Do not infer readiness from `deleted=0` or other scan
  counters. Query the exact UUID and current-job endpoint; do not create a
  replacement preview merely to investigate.

  If a server replica is replaced while a preview is unconfirmed, recovery uses
  the last valid atomic `current-preview.json` checkpoint. A saved `previewing`
  job may continue under the **same UUID**, with its original cutoff and deadline;
  progress since the last saved cursor can be rescanned. A saved `ready` job keeps
  its original confirmation expiry. Neither path confirms deletion or renews a
  deadline. If startup cannot read the checkpoint, follow the explicit
  `/recover` procedure below; that endpoint retries only an eligible startup
  read, not a failed scan or terminal checkpoint write. Confirmed deletion is
  never automatically resumed after replacement.
- **`Blob root is busy`:** `.ci-blob-retention.lock` has a conflicting live
  handle; the lock file normally remains after release. Let the current server
  operation finish, or stop the server gracefully if necessary. If the server is
  stopped but SMB still reports a conflict, ask the storage owner to diagnose it.
  Do not unlink the lock while a process may hold it: removing its path does not
  release the open handle and can create a second lock identity.
- **`Unsafe or replaced private expiry metadata directory` or access denied:**
  This is not evidence of a lock holder. Have the storage owner check the
  effective UID, mode, path/descriptor identity and access **as seen from the
  API mount**, then restore the required access to the **same existing state**.
  If identity or integrity cannot be established, leave retention off and
  escalate rather than adopting an empty directory. With 6.13.2, an event held
  because expiry could not be checked retries from its durable queue. This
  includes an unreadable, replaced or invalid ledger and SQLite read failures.
  Look for `drain_batch_transient_retry` with `error=Expiry lookup unavailable`:
  warnings are sampled, not a count of failed events. Once that same ledger
  is trustworthy again, no second event POST or restart is needed. Monitor
  queue depth and free space: retries do not repair corruption or create more
  capacity. Older builds may have committed `$blob_error`.
- **Only the retention checkpoint is unreadable:** If the expiry ledger can
  still be checked, ordinary blob writes can continue. If the admin status
  says `Online retention checkpoint could not be recovered`, startup recovery
  has failed. On 6.13.2, look for `operation`, `component`, and `reason` in the
  server log. After repairing an access or I/O failure during `read_checkpoint`
  on the same mount, an admin can send **`POST /admin/blobs/prune/recover`**
  (no body). `202` means a background read is pending, not that recovery
  succeeded. Check with authenticated `GET /admin/blobs/prune`: expect the
  recovered job or the specific `404 No matching current blob-prune job`.
  GET never initiates recovery. A recovered unconfirmed job retains its UUID,
  cutoff and deadlines; a confirmed deletion does not resume.

  The recovery POST is not a general reset. It returns `409` when healthy,
  shutting down, or when the failure was not a retryable read (for example,
  corrupt checkpoint contents, an uncertain confirmation, a failed rewrite or
  a replaced ownership lock). Investigate rather than looping. If a reload is
  required after that investigation, use a graceful, nonoverlapping restart
  against trustworthy storage. Do not start a new preview or confirm an apply
  to test recovery.

If the ledger is **corrupt** or SQLite reports a journal needing recovery, do
not treat it as a permission problem or remove the journal. Preserve the state
and escalate; the documented [offline procedure](service-setup.md#offline-maintenance-window-required)
for a valid hot journal requires a separately authorized window and confirmation.
It is not an unlock command and can delete eligible payloads.

Verify ingestion with a non-sensitive test event: confirm it drains and its
**new** blob reference resolves. `/status` 200 or `/events` 202 alone is not
proof of a completed write. This does not backfill historical `$blob_error`
fields; repairing those requires a retained original source and separate
authorization.

Before enabling an unattended job, resolve the provisioning and credential
prerequisites below. If the deployed server's storage or writer configuration
cannot support online apply, leave unattended deletion disabled.

### 2. Establish the approved scheduled-job and credential path

Ask the platform owner to confirm an approved, platform-managed **Azure Container
Apps scheduled Job** path for the deployment you actually operate. On `main`,
`amplifier-online.yaml` is the v2 API manifest and does not configure a retention
job; `amplifier-online.v1.yaml` is the legacy manifest. Neither source file
establishes which version is live or which job workflow is approved. Use the
[Azure scheduled-jobs reference](https://learn.microsoft.com/en-us/azure/container-apps/jobs#scheduled-jobs)
for platform concepts. This is a setup checklist, not a provisioning recipe.

Have the approved path supply and review these settings:

| Setting | Required choice |
|---|---|
| Schedule | `0 3 * * *`: daily at **03:00 UTC**, configurable by the operator; unlike the local systemd example, this does not follow Pacific daylight saving |
| Retention age | Explicit `--older-than 60d` in this example: **operator policy**, not a release default; scheduled age is required and manual `blobs prune` remains `30d` by default |
| Image | Observed `sha256` digest of the reviewed image delivered through the approved build/import pipeline; a commit-SHA tag can be rebuilt by nightly refresh and is not immutable content |
| Command | Run the installed `context-intelligence-server` console entrypoint with the arguments below, after the reviewed credential bootstrap; do not start the API |
| Per-execution limits | Parallelism **1**, replica completion count **1**, retry limit **0** |
| Outer timeout | Greater than **1200 + 120 seconds**, with headroom for credential bootstrap, startup, and shutdown, within the approved platform's limit |
| Access | Registry pull permission for the pinned image and HTTPS access to the approved API route, including DNS/TLS and any APIM policy |
| Storage/credentials | Private ephemeral credential scratch space only; no server `/data` mount, Neo4j credentials, or storage-delete RBAC is needed by this API client |

Parallelism 1 limits replicas **within one execution**; it is not a global mutex
between cron executions. Executions can overlap. The server's one-current-job
guard makes another scheduled invocation return `skipped_busy` without taking
over or cancelling that job. Do not add automatic retries to defeat this guard.
The timeout above is a job-budget requirement, not a claim that Azure generally
has a 30-minute limit. Confirm the actual platform limit before provisioning.

The image installs the console entrypoint from `pyproject.toml`
`[project.scripts]` (`context_intelligence_server.cli:main`). Override the shipping
`Dockerfile`'s `./docker-entrypoint.sh` bootstrap **as well as** its default server
command: merely changing arguments still runs credential-generating bootstrap
code. The reviewed job startup must obtain the token, invoke the console command,
and clean up, without starting an API listener. Do **not** assume Azure CLI or
`azure-identity` is installed in the current image.

**Credential bootstrap is an external prerequisite, not an implemented feature.**
Before unattended use, arrange a reviewed bootstrap through the approved platform
path that:

1. Uses the job's managed identity to obtain a **fresh API-audience Entra JWT for
   each run**, requesting the API's expected `.default` scope
   (`api://<api-client-id>/.default` for the registration described in the
   [identity guide](identity-management.md#service-callers-entra-app-tokens)).
   A token for Azure Resource Manager or storage is not an API token.
2. Has the API's `IdentityAdmin` App Role (or the configured `entra_admin_role`)
   enabled for **Application** members and assigned to the caller's service
   principal. An existing authorized administrator must register the caller's
   `oid` through `PUT /admin/identities/{oid}`, mapping it to the intended
   contributor. Azure RBAC `Reader`/`Contributor` roles do **not** confer API admin
   authority; neither do the API's data roles alone.
3. Verifies that the chosen HTTPS route, **including APIM**, accepts app-only admin
   requests to the retention endpoints. A delegated-user route working is not
   evidence that a managed-identity token works through that route.
4. Checks that token lifetime covers the work budget **and cancellation budget**,
   plus startup margin, before invoking the client. The CLI reads one bearer
   credential; it neither obtains nor refreshes tokens, nor provides this
   preflight lifetime check.
5. Writes the raw JWT to a private scratch file owned by the client user: regular,
   mode `0400` or `0600`, neither symlinked nor hardlinked, at most **8192 bytes**.
   Use a private directory and arrange cleanup on normal exit and interruption,
   with ephemeral-storage cleanup after forced termination. Never put token
   contents in arguments, logs, shell tracing, or committed configuration.

Despite its name, `--admin-key-file` contains the **JWT**, not a shared admin key,
in Entra mode. Do not substitute a data key or a long-lived token file. No
credential-bootstrap implementation or dependency installation is provided here.

### 3. Preview production, review, then explicitly approve deletion

After verifying the server and unattended-execution prerequisites above, run the
approved job once with **`--dry-run`**, leaving its recurring schedule disabled. This is
the client command the reviewed bootstrap invokes; the endpoint and scratch path
are **placeholders**, not a real endpoint or an existing credential:

```bash
context-intelligence-server blobs prune-scheduled \
  --online --older-than 60d \
  --server-url "https://<approved-api-endpoint>" \
  --admin-key-file /private/retention-admin.jwt \
  --max-runtime 1200 --cancel-timeout 120 --dry-run
```

Dry-run creates a preview and cancels **only its owned preview UUID**, observing
cancellation before reporting `dry_run`. A pre-existing active job produces
`skipped_busy`; that is not a completed preview. Inspect the sanitized JSON
receipt's cutoff, eligible file count, logical/allocated bytes, errors/changes,
and cleanup state. Allocated bytes are an estimate, not promised space savings.
Retain the receipt for operator review without credential/bootstrap logs.

The **first apply includes the existing backlog** whose recognized payload
`mtime_ns` is strictly older than server preview-start time minus 60 days. This
is storage modification age, **not session age or last-access age**; equality,
future-dated files, and changed candidates are retained. Confirm the backlog and
policy with the data owner before approval. A preview is an estimate; apply
rescans and can report different counts.

After explicit approval, remove **only `--dry-run`** from the reviewed command
and enable the approved schedule. **Without `--dry-run`, `prune-scheduled` applies
deletion without an interactive prompt. There is no `--apply` flag for this
command.** It deletes recognized eligible blob payloads, not Neo4j graphs/session
metadata, queues, or unknown files. Keep expiry tombstones and the retention
lock/ledger: tombstones prevent replay from rehydrating expired payloads, and
authenticated reads of absent expired blobs return **410 `blob_expired`**.

### 4. Monitor, disable, and update deliberately

Collect the sanitized receipt and process exit code for every execution.
Exit zero can mean `completed`, `dry_run`, **or `skipped_busy`**, so monitor the
outcome, not just the exit code. Alert on `failed`, `cancel_unconfirmed`, nonzero
exits, and repeated busy skips. Keep the owned UUID for investigation; HTTP 202
or `cancelling` does not establish successful completion or cancellation. See
[nightly client behavior](service-setup.md#nightly-online-pruning--explicit-unattended-opt-in)
for receipt and deadline semantics.

Disable future starts through the approved platform-managed job path when
pausing retention. **Disabling the schedule does not cancel an active server
UUID job.** Allow the client its SIGTERM cleanup window where possible; after
forced termination, network loss, or `cancel_unconfirmed`, inspect/cancel the
specific UUID using the existing
[status/cancel commands](service-setup.md#online-keep-ingestion-available), with
the same HTTPS URL and a fresh authorized admin credential. Observe a terminal
state; never cancel an unrelated "current" job or bulk-delete storage as cleanup.

Keep the job image pinned independently of routine API revision changes. Update
the image pin, command, bootstrap, and schedule only through the reviewed
pipeline/platform job-update path, then repeat dry-run review before re-enabling
apply. Do not create redundant projects, mutate the server volume, or upgrade
Amplifier Online merely to make this checklist appear provisioned.

---

## Updating the server (build & deploy a new version — Neo4j-safe)

Runbook for shipping **6.13.0** without reprovisioning Neo4j or the server volume.
Placeholders in `<angle-brackets>`.

### 6.11 to 6.13 upgrade and rollback boundary

**Use a planned stop/handoff, not overlapping rolling revisions on shared
`/data`.** 6.13 takes a nonblocking exclusive lock on the canonical state root
before starting workers and holds it for the whole lifespan. An upgraded
predecessor prevents an upgraded successor from starting until shutdown releases
ownership. A 6.11 writer does **not** honor this lock or expiry tombstones:
absence of lock contention does not make mixed-version operation safe.

The actual Azure handoff is **not qualified here**. First rehearse the approved
platform-managed stop/start and restore procedure in an isolated equivalent
deployment. Azure Files remains **unqualified**, including state-root/identity
locking, directory fsync, identity mutation/restart and SQLite durability—not
just retention scanning. Qualify those contracts on disposable equivalent storage
before approving this upgrade on that backing; disabling pruning is insufficient.
This is a deployment and rollback rehearsal, not a per-run retention step.

**Operator checklist — before allowing the successor to write:**

1. **Gate automatic replacement.** Arrange the maintenance window, producer
   buffering/retry plan, and approved platform controls before publishing into a
   production-deploy trigger. Matching main pushes can deploy; nightly image
   rebuilds can replace commit-named image tags, but the scheduled workflow does
   not deploy those builds automatically. Neither is a safe handoff mechanism by
   itself. Keep retention schedules
   disabled during the transition, and inspect/cancel any active owned job using
   the [existing UUID procedure](#4-monitor-disable-and-update-deliberately).
2. **Inventory the actual configuration privately.** Resolve canonical paths from
   effective settings, not just the illustrative `/data` layout:
   - `queues_path` and its entire live spool, offsets, dead letters and retry
     evidence; `recovery.queues_path`, `recovery.receipt_store_path`,
     `recovery.claims_store_path`, and `recovery.guard_lease_path` where used.
     Omitted recovery paths derive beside the live queue. The live queue, claim
     ledger, and enabled recovery queue/receipt ledger must be **direct children**
     of the live queue's canonical parent (the exclusive state root).
   - `blob_path`, payloads, `.ci-blob-retention.lock`, and the complete private
     `.ci-blob-retention/` state if present: expiry database, journals and
     current-job snapshot. Do not omit tombstones because payloads are absent.
   - The selected `api_keys_store_path` or `entra_identities_store_path` and its
     `<store-name>.lock` sidecar. Identity storage is independently locked and may
     be outside the state root; keep its configured location and writable trusted
     parent. Include the state-root `.context-intelligence-server.lock` if present.
3. **Quiesce every writer, then back up consistently.** Stop the old revision and
   external/standalone writers through their approved platform/service managers.
   Wait for all actual I/O, drainers and identity cleanup to settle and ownership
   to be released normally; a cancelled await or a traffic switch is not proof.
   Never unlink a root lock, identity sidecar or retention lock to force startup.
   Hung I/O has no promised finite graceful shutdown; stop the procedure and
   investigate rather than force-unlock. With writers quiescent, take and verify
   a consistent backup of **all coupled state above**, preserving ownership,
   modes and regular-file semantics. Use a reviewed SQLite-consistent backup
   method; do not blindly copy live databases/WAL files or discard journals.
   A share snapshot alone does not cover stores outside the share or establish
   application consistency. Record matching configuration/secret references
   privately; do not dump credential contents. Plan reconciliation with graph
   state and producer-held events without changing the Neo4j VM in this rollout.
4. **Match the actual artifact and start once.** Approve the image produced for
   6.13.0 and record its observed registry **`sha256` digest**, including the
   imported deployment image. A commit-SHA tag is not immutable: nightly refresh
   can rebuild it. Do not invent a release tag or infer installed version from
   source metadata. Only after the predecessor has fully stopped, start the
   successor as **one replica, one worker** against the same canonical roots,
   using the approved non-overlapping platform path. If that path cannot enforce
   the ordering, do not deploy. Keep scoped claims, grants, identity bindings,
   external credential references and storage layout intact.
5. **Verify before restoring traffic/producers.** Confirm the actual image digest
   and installed package version **6.13.0**; `/version.version` and
   `/status.server_version` must match. Platform health alone is insufficient:
   check top-level `/status` fields `identity_ready: true`, `identity_reason: null`,
   `neo4j_connected: true`, `neo4j_query_connected: true`, `recovery_complete`
   and `recovery_error`. Inspect queue backlog and authenticated queue APIs
   (and recovery APIs when enabled),
   check expected blob reads and external/offline consumers against the new API,
   and confirm identity/auth enforcement without printing credentials. Backlog
   can remain while draining; do not disable scoped access or discard denied
   claims/queues to accelerate readiness. No destructive prune is needed for
   upgrade verification. Resume producers only after these checks are accepted.

**Rollback gate — an image revert is not a state rollback.** Do not run 6.11
against migrated or post-retention 6.13 state unless compatibility for that exact
state and binary is evidenced and explicitly approved. Otherwise require a
reviewed, consistent restore of the **entire pre-upgrade coupled state**, matching
old image/configuration and a non-overlapping handoff. Account for events accepted
after the backup, producer replay, queue offsets/receipts, claim/identity bindings
and graph effects. The operator must approve reconciliation or any loss of
post-backup accepted data; restoring an old snapshot is not silently lossless.

Legacy receipt initialization replaces the database schema; it does not retain
an automatic old-schema backup. `recovery.permit_required: false` is client
protocol compatibility, **not schema downgrade** (see
[native recovery](native-recovery.md#upgrade-and-rollback-state-compatibility)).
Old readers do not understand new mapped blob URIs, and old writers can rehydrate
expired ordinary blobs even if tombstones remain. Disabling cron, cancelling a
job, or changing the image cannot restore deleted payloads. Never clear expiry
metadata to "roll back". Physical-first reads can read separately restored bytes,
but payload-only restoration does not clear expiry or supply a supported
unexpire/rollback procedure; keep tombstones and require a reviewed restore plan.
No automatic downgrade/restore tool or tested full rollback is promised here.

**Pre-flight**
- Repo `pyproject.toml` version == the version you're shipping.
- `Dockerfile` `FROM` is the **approved MCR Azure Linux base** (not Docker Hub /
  any non-approved base). If not, STOP — it fails S360.
- Build from a clean, committed tree; capture `<sha> = git rev-parse --short HEAD`.

**1. Build + deliver via CI push-to-deploy.** Bump `pyproject.toml`, commit on the
approved base, and push — CI builds `ghcr.io/<owner>/<repo>-api:<sha>` and the
provisioner imports it into `amplifieronlinecr`:
```bash
git commit -am "release: v6.13.0" && git push
```
There is **no manual `az acr build`** — the shared platform ACR rejects direct
pushes (`UNAUTHORIZED`), and compliance is enforced **in CI** (approved `FROM` base
→ Trivy CRITICAL/HIGH gate → SBOM + provenance attestation) before the image is
imported. Watch the run and confirm the new revision:
```bash
amplifier-online status
```

**2. Update only the reviewed image reference in the manifest.** Record the
observed imported image digest; the placeholder below is not a published image.
Ensure the approved deploy request selects that same digest: an explicit image
in the CI request can override the manifest pin.
```yaml
services:
  api:
    image: amplifieronlinecr.azurecr.io/<approved-image>@sha256:<observed-digest>
    port: 8000
```
Do **not** change `name`, `stack`, `port`, the `/data` volume, `resources`, or any
`NEO4J__*` env leaves. Preview first: `amplifier-online up --dry-run` — expect it
to report the image reference change and **nothing** about the volume, Neo4j,
or infra.
If it wants to recreate the volume or change infra, STOP.

**3. Deploy only through the approved non-overlapping handoff above.**
`amplifier-online up` creates a revision on the existing app/volume/VNet, but is
**not by itself a verified stop-before-start procedure**. Do not run it against
an active predecessor and assume the new lock makes rolling replacement safe.

**4. Re-apply the password secretRef env (REQUIRED after every `up`).** `up`
rewrites the container's entire env list; the non-secret `NEO4J__*` leaves survive
(they're in the manifest) but the password secretRef mappings are wiped. On Neo4j
**Community**, both clients reference the **one** shared secret:
```bash
az containerapp update -n <container-app-name> -g <resource-group> \
  --set-env-vars \
    AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__ADMIN__PASSWORD=secretref:neo4j-password \
    AMPLIFIER_CONTEXT_INTELLIGENCE_SERVER_NEO4J__CYPHER_QUERY__PASSWORD=secretref:neo4j-password
```
> Bake this step into `deploy.sh` so a version bump can never boot without the
> Neo4j password (a missing password trips the fail-loud validators and *looks*
> like a Neo4j outage but is really a missing-env problem).

**5. Verify:** use `amplifier-online status` + `amplifier-online logs --since 10`
and the version, readiness, authenticated API and backlog checks above. Expect
one running writer, no `access_mode` validation error, and Neo4j connected on
**both** clients; a Running/Healthy revision alone is not release acceptance.

### Neo4j safety — guarantees & do-NOT-touch list

**Why `amplifier-online up` cannot disturb Neo4j:** the Neo4j VM is a **separate
Azure resource, not declared in `amplifier-online.yaml`**. `up` only reconciles the
container app + its declared resources (image, port, `/data` volume, env). It has
no handle on the VM, its managed disk, or its data — it cannot touch them. The
server's `/data` volume is unrelated to Neo4j storage; a tag-only image bump does
not alter it.

**Do NOT touch during a version bump** (these are the *only* ways to break Neo4j):
- The Neo4j VM, its data disk, or snapshots/backups.
- **VNet / subnet / NSG rules** — especially the Bolt `7687` allow-rule from the
  app subnet. Don't bundle network edits into a deploy window.
- The `NEO4J__*__URL` values (private Bolt endpoint) — keep pointing at the same
  `<neo4j-private-address>:7687`. A wrong URL = server up, graph unreachable.
- The Key Vault secret **values** (`context-intelligence-neo4j-user/-password`).
  Re-applying the secret**ref** mapping is fine and required; changing the secret
  **value** rotates the shared account and must be coordinated with the VM.
- The single-account model — do **not** invent a second read-only account on
  Community; there is only one pair.

**On Community, prefer the flat single-account config** (`NEO4J_URL` /
`NEO4J_USER` / `NEO4J_PASSWORD`) over the structured block: one account means the
structured split buys no isolation and adds the `ACCESS_MODE=READ` defaults trap.
The structured block (both passwords → the same secret) becomes worthwhile **only
if you move to Neo4j Enterprise** and create a genuine read-only account with its
own second secret.

---

## Persistence & durability — what survives a version bump

Keeping the volume declaration unchanged preserves its backing resource across
image changes. This is **not** a guarantee of schema compatibility, safe
overlapping writers, or image-only rollback: follow the
[6.11 to 6.13 handoff and rollback gate](#611-to-613-upgrade-and-rollback-boundary).

- **Server `/data`** — blobs (`/data/blobs`), the **oid identity map**
  (`/data/identity/entra-identities.json`), durable ingest queues (`/data/queues`),
  and logs — lives on an **Azure Files share**, a separate durable resource that
  exists *independently* of the container image/revision. The image is stateless
  compute; the share is stateful backing storage. `up` swaps the compute and
  **re-mounts the same share** at `/data`. Nothing about a new revision recreates
  or empties it.
- **The oid identity map survives two ways:** (1) the file is on the durable share,
  so a redeploy finds the existing authoritative map; (2) the `ENTRA_IDENTITIES`
  seed is idempotent — it only populates an **empty** store, so it never overwrites
  runtime identity edits made via the admin API.
- **Key Vault is READ-ONLY in this flow.** `keyvaultref`/`secretref` only *read*
  secret values at resolve time; nothing in the deploy writes to the vault. Mapping
  a secretRef creates a reference *to* the secret — it does not mutate it. The
  managed identity needs only **Key Vault Secrets User** (read).
- **Neo4j data** lives on the VM's **persistent managed data disk**, entirely
  outside the manifest (see Neo4j safety, above). Untouched by any server redeploy.

### Infrastructure actions that can lose `/data` — avoid during a version bump

| Destructive action | Why it loses data |
|--------------------|-------------------|
| Remove/rename the `volume:` block | New revision has no `/data` mount → writes to ephemeral FS |
| Change `mount_path` | App reads an empty path; share persists but is "gone" from the server's view |
| Change `size_gib` **or** add/change `tier` | Resize/tier change can **re-provision a new, empty share — no data migration** |
| `amplifier-online destroy` | Tears down per-project resources including the share |
| Delete/re-provision the Azure Files share or storage account out-of-band | Removes the backing store |

`size_gib: 16` is safe to leave unchanged — leaving it is the safe path. **Treat
any `size_gib`/`tier` edit as potentially destructive.** Keep infrastructure
unchanged; the reviewed image reference and operational handoff are separate.

### Protect-the-durable-data checklist (before a version bump)

```
[ ] Manifest diff shows ONLY the reviewed image reference change.
    volume block byte-identical: mount_path: /data, size_gib: 16
    (no size_gib change, no tier added, no mount_path change).
[ ] `amplifier-online up --dry-run` reports ONLY the image/revision change —
    NO volume, share, or storage change. If it mentions volume/storage → STOP.
[ ] Complete the quiescent, consistent coupled-state backup and rollback review
    above; a live share snapshot alone is not sufficient.
[ ] Do NOT run `amplifier-online destroy`; do NOT touch the share/storage account.
[ ] Key Vault: READ + map only (secretref/keyvaultref). No `az keyvault secret set`.
[ ] After `up`: re-apply the password secretRef env (mandatory every up), then
    verify /data intact — blobs under /data/blobs, and
    /data/identity/entra-identities.json non-empty and unchanged.
```
