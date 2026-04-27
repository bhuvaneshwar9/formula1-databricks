# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — ADLS Gen2 Mount Setup
# =============================================================================
# Mounts Azure Data Lake Storage Gen2 containers (bronze, silver, gold)
# using a Service Principal with OAuth 2.0 client credentials.
#
# Pre-requisites:
#   • Azure Key Vault-backed secret scope named "formula1-scope"
#   • Secrets: formula1-client-id, formula1-tenant-id, formula1-client-secret
#   • ADLS Gen2 account with containers: raw (bronze), processed (silver), presentation (gold)
# =============================================================================

# COMMAND ----------

# ── Configuration ─────────────────────────────────────────────────────────────
STORAGE_ACCOUNT_NAME = "formula1dl"          # Replace with your storage account name
CLIENT_ID            = dbutils.secrets.get(scope="formula1-scope", key="formula1-client-id")
TENANT_ID            = dbutils.secrets.get(scope="formula1-scope", key="formula1-tenant-id")
CLIENT_SECRET        = dbutils.secrets.get(scope="formula1-scope", key="formula1-client-secret")

# Container → mount-point mapping
CONTAINERS = {
    "raw":          "/mnt/formula1dl/raw",          # Bronze — raw Ergast CSV/JSON files
    "processed":    "/mnt/formula1dl/processed",    # Silver — cleaned & joined Delta tables
    "presentation": "/mnt/formula1dl/presentation", # Gold  — aggregated standings
}

# COMMAND ----------

# ── OAuth Spark configuration ──────────────────────────────────────────────────
def get_spark_configs(storage_account: str, client_id: str, tenant_id: str, client_secret: str) -> dict:
    """Return the Spark conf dict required for ADLS Gen2 OAuth authentication."""
    endpoint = f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    return {
        f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net":
            "OAuth",
        f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net":
            "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
        f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net":
            client_id,
        f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net":
            client_secret,
        f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net":
            endpoint,
    }

# COMMAND ----------

# ── Mount helper ───────────────────────────────────────────────────────────────
def mount_adls(storage_account: str, container: str, mount_point: str) -> None:
    """
    Mount a single ADLS Gen2 container.
    Skips silently if the mount already exists (idempotent).
    """
    existing_mounts = [m.mountPoint for m in dbutils.fs.mounts()]

    if mount_point in existing_mounts:
        print(f"[SKIP]  {mount_point} — already mounted")
        return

    configs = get_spark_configs(storage_account, CLIENT_ID, TENANT_ID, CLIENT_SECRET)
    source  = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"

    try:
        dbutils.fs.mount(
            source                = source,
            mount_point           = mount_point,
            extra_configs         = configs,
        )
        print(f"[OK]    {mount_point} → {source}")
    except Exception as e:
        print(f"[ERROR] Failed to mount {mount_point}: {e}")
        raise

# COMMAND ----------

# ── Unmount helper (run manually if re-mounting is needed) ────────────────────
def unmount_adls(mount_point: str) -> None:
    """Unmount a previously mounted ADLS container."""
    existing_mounts = [m.mountPoint for m in dbutils.fs.mounts()]
    if mount_point in existing_mounts:
        dbutils.fs.unmount(mount_point)
        print(f"[UNMOUNTED] {mount_point}")
    else:
        print(f"[SKIP] {mount_point} — not currently mounted")

# COMMAND ----------

# ── Mount all containers ───────────────────────────────────────────────────────
print("=" * 60)
print("  FORMULA 1 — Mounting ADLS Gen2 containers")
print("=" * 60)

for container_name, mount_pt in CONTAINERS.items():
    mount_adls(STORAGE_ACCOUNT_NAME, container_name, mount_pt)

print("\nAll mount operations completed.")

# COMMAND ----------

# ── Verify mounts ──────────────────────────────────────────────────────────────
print("\nActive Formula 1 mount points:")
print("-" * 50)
for m in dbutils.fs.mounts():
    if "formula1dl" in m.mountPoint:
        print(f"  {m.mountPoint:40s}  →  {m.source}")

# COMMAND ----------

# ── Smoke-test: list root of each container ────────────────────────────────────
print("\nContainer root listings (smoke test):")
print("-" * 50)
for container_name, mount_pt in CONTAINERS.items():
    try:
        files = dbutils.fs.ls(mount_pt)
        print(f"\n  [{container_name.upper()}]  {mount_pt}")
        for f in files[:5]:           # show first 5 entries max
            print(f"    {f.name}")
        if len(files) > 5:
            print(f"    ... and {len(files) - 5} more")
    except Exception as e:
        print(f"  [{container_name.upper()}]  {mount_pt}  — {e}")
