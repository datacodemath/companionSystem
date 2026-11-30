#!/usr/bin/env bash
# Production migration helper: old Docker profile-os -> rootless Podman/Quadlet `companions`.
# Usage:
#   migrate_companions.sh rehearse          # Shadow rehearsal on 127.0.0.1:19000/19080 (prod untouched)
#   migrate_companions.sh cutover           # Final consistent sync + switch to 127.0.0.1:8000/8080
#   migrate_companions.sh rollback-cutover  # Stop Podman companions and restart old Docker containers
set -euo pipefail

MODE="${1:-}"
SVC_USER="svc-companions"
API_USER="platform-api"
REPO="ghcr.io/andresmejiaro/companions-platform"
SRC_DATA="/var/lib/docker/volumes/profile-os_profile-os-data/_data"
SRC_OAUTH="/var/lib/docker/volumes/profile-os_profile-os-mcp-oauth-state/_data"
DST_ROOT="/var/lib/platform/companions"
CFG_DIR="/etc/platform/services/companions"

sync_prod_state() {
  echo "=== Syncing consistent SQLite + files snapshot from Docker volumes ==="
  python3 - "$SRC_DATA" "$SRC_OAUTH" "$DST_ROOT" <<'PY'
import pathlib, shutil, sqlite3, sys

src_data = pathlib.Path(sys.argv[1])
src_oauth = pathlib.Path(sys.argv[2])
dst_root = pathlib.Path(sys.argv[3])
dst_data = dst_root / "data"
dst_oauth = dst_root / "oauth-state"
dst_data.mkdir(parents=True, exist_ok=True)
dst_oauth.mkdir(parents=True, exist_ok=True)

def backup_sqlite(src: pathlib.Path, dst: pathlib.Path) -> None:
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    if tmp.exists():
        tmp.unlink()
    sconn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    dconn = sqlite3.connect(str(tmp))
    try:
        sconn.backup(dconn)
        dconn.commit()
    finally:
        dconn.close()
        sconn.close()
    # Remove any stale WAL/SHM next to destination before atomic replace
    for suffix in ("-wal", "-shm"):
        w = pathlib.Path(str(dst) + suffix)
        if w.exists():
            w.unlink()
    tmp.replace(dst)

# 1. Main Profile OS SQLite DB
backup_sqlite(src_data / "profile_os.db", dst_data / "profile_os.db")

# 2. Profiles & shared_files directories
for sub in ("profiles", "shared_files"):
    sdir = src_data / sub
    ddir = dst_data / sub
    if sdir.is_dir():
        if ddir.exists():
            shutil.rmtree(ddir)
        shutil.copytree(sdir, ddir)

# 3. OAuth state & closeout replay protection
if (src_oauth / "clients.json").is_file():
    shutil.copy2(src_oauth / "clients.json", dst_oauth / "clients.json")
for db_name in ("clients.json.bindings.sqlite3", "closeout-codes.sqlite3"):
    sdb = src_oauth / db_name
    if sdb.is_file():
        backup_sqlite(sdb, dst_oauth / db_name)

print("Snapshot sync complete.")
PY
  chown -R "${SVC_USER}:${SVC_USER}" "${DST_ROOT}/data" "${DST_ROOT}/oauth-state"
  chmod 0700 "${DST_ROOT}/data" "${DST_ROOT}/oauth-state"
}

write_quadlets() {
  local backend_port="$1"
  local mcp_port="$2"
  local live_health_url="$3"
  local live_mcp_url="$4"
  local svc_uid
  svc_uid=$(id -u "$SVC_USER")
  local quadlet_dir="/etc/containers/systemd/users/${svc_uid}"
  install -d -o root -g root -m 0755 "$quadlet_dir"

  cat >"${quadlet_dir}/companions.network" <<'EOF'
[Unit]
Description=Isolated rootless Podman network for companions

[Network]
NetworkName=companions-net
EOF

  cat >"${quadlet_dir}/companions-backend.container" <<EOF
[Unit]
Description=Companions Backend (rootless Podman Quadlet)
After=network-online.target

[Container]
Image=localhost/platform-companions:active
ContainerName=companions-backend
Network=companions.network
UserNS=keep-id
ReadOnly=true
Tmpfs=/tmp:rw,noexec,nosuid,size=64m
DropCapability=ALL
NoNewPrivileges=true
PidsLimit=128
PodmanArgs=--memory=512m --cpus=1.0
EnvironmentFile=${CFG_DIR}/secrets.env
EnvironmentFile=${CFG_DIR}/config.env
Environment=PYTHONDONTWRITEBYTECODE=1
Environment=PROFILE_OS_DATA_DIR=/app/data
Environment=PROFILE_OS_AUTH_ENABLED=1
Environment=PROFILE_OS_IDENTITY_FILE=/app/identity.md
Volume=${DST_ROOT}/data:/app/data:rw
Volume=${CFG_DIR}/identity.md:/app/identity.md:ro
PublishPort=127.0.0.1:${backend_port}:8000
Exec=/bin/sh -c 'python -m profile_os.bootstrap_bridge --data-dir /app/data --secret "\$PROFILE_OS_MCP_BACKEND_BEARER" --profiles "\$PROFILE_OS_MCP_BACKEND_PROFILES" && uvicorn profile_os.api:app --host 0.0.0.0 --port 8000'
PodmanArgs=--health-cmd "[\"python\",\"-c\",\"import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).read()\"]"
HealthInterval=10s
HealthTimeout=3s
HealthRetries=6

[Service]
Restart=on-failure
RestartSec=3
TimeoutStartSec=90

[Install]
WantedBy=default.target
EOF

  cat >"${quadlet_dir}/companions-mcp.container" <<EOF
[Unit]
Description=Companions MCP (rootless Podman Quadlet)
After=companions-backend.service
Requires=companions-backend.service

[Container]
Image=localhost/platform-companions:active
ContainerName=companions-mcp
Network=companions.network
UserNS=keep-id
ReadOnly=true
Tmpfs=/tmp:rw,noexec,nosuid,size=64m
DropCapability=ALL
NoNewPrivileges=true
PidsLimit=128
PodmanArgs=--memory=512m --cpus=1.0
EnvironmentFile=${CFG_DIR}/secrets.env
EnvironmentFile=${CFG_DIR}/config.env
Environment=PYTHONDONTWRITEBYTECODE=1
Environment=PROFILE_OS_BRIDGE_BASE_URL=http://companions-backend:8000
Environment=MCP_OAUTH_STATE_FILE=/app/oauth-state/clients.json
Environment=MCP_CLOSEOUT_CODE_STATE_FILE=/app/oauth-state/closeout-codes.sqlite3
Volume=${DST_ROOT}/oauth-state:/app/oauth-state:rw
PublishPort=127.0.0.1:${mcp_port}:8080
Exec=uvicorn profile_os.mcp_server:app --host 0.0.0.0 --port 8080
PodmanArgs=--health-cmd "[\"python\",\"-c\",\"import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=2).read()\"]"
HealthInterval=10s
HealthTimeout=3s
HealthRetries=6

[Service]
Restart=on-failure
RestartSec=3
TimeoutStartSec=90

[Install]
WantedBy=default.target
EOF

  chown root:root "${quadlet_dir}"/*
  chmod 0644 "${quadlet_dir}"/*

  cat >"${CFG_DIR}/policy.json" <<EOF
{
  "service": "companions",
  "allowed_repo": "${REPO}",
  "socket_path": "/run/platform-services/companions/deploy.sock",
  "state_file": "${DST_ROOT}/state/current-release.json",
  "authfile": "${CFG_DIR}/registry-auth.json",
  "secrets_env_file": "${CFG_DIR}/secrets.env",
  "identity_file": "${CFG_DIR}/identity.md",
  "active_tag": "localhost/platform-companions:active",
  "backend_unit": "companions-backend.service",
  "mcp_unit": "companions-mcp.service",
  "canary_backend_port": 19100,
  "canary_mcp_port": 19180,
  "live_health_url": "${live_health_url}",
  "live_mcp_url": "${live_mcp_url}",
  "startup_timeout_seconds": 45
}
EOF
  chown root:root "${CFG_DIR}/policy.json"
  chmod 0644 "${CFG_DIR}/policy.json"
}

if [ "$MODE" = "rehearse" ]; then
  echo "=== PHASE 1: BOOTSTRAP svc-companions FOR SHADOW REHEARSAL (19000/19080) ==="
  if ! id -u "$SVC_USER" >/dev/null 2>&1; then
    useradd --create-home --shell /usr/sbin/nologin "$SVC_USER"
  fi
  if ! grep -q "^${SVC_USER}:" /etc/subuid; then
    usermod --add-subuids 365536-431071 --add-subgids 365536-431071 "$SVC_USER"
  fi
  gpasswd -d "$SVC_USER" docker >/dev/null 2>&1 || true

  SVC_UID=$(id -u "$SVC_USER")
  loginctl enable-linger "$SVC_USER"
  systemctl start "user@${SVC_UID}.service"

  install -d -o root -g "$SVC_USER" -m 0750 "$CFG_DIR"
  install -d -o "$SVC_USER" -g "$SVC_USER" -m 0750 "$DST_ROOT"
  install -d -o "$SVC_USER" -g "$SVC_USER" -m 0700 "${DST_ROOT}/data" "${DST_ROOT}/oauth-state" "${DST_ROOT}/state"

  # Scoped secret extraction from /opt/profile-os/.env (profile-os & mcp ONLY, NO life-mcp secrets!)
  python3 - "$CFG_DIR" <<'PY'
import os, pathlib, sys
cfg = pathlib.Path(sys.argv[1])
src = pathlib.Path("/opt/profile-os/.env")
secret_keys = {
    "PROFILE_OS_MCP_BACKEND_BEARER",
    "MCP_CONNECTOR_TOKEN",
    "MCP_CONNECTOR_TOKENS",
    "MCP_OAUTH_SIGNING_KEY",
    "MCP_CLOSEOUT_SIGNING_KEY",
}
config_keys = {
    "PROFILE_OS_MCP_BACKEND_PROFILES",
    "MCP_PUBLIC_BASE_URL",
    "MCP_AUTH_REQUIRED",
    "PROFILE_OS_SEED_DEMO_PROFILES",
    "MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS",
    "MCP_OMIT_OUTPUT_SCHEMAS",
    "PROFILE_OS_READ_ONLY",
    "MCP_ALLOWED_ORIGINS",
    "MCP_OAUTH_ALLOWED_REDIRECT_HOSTS",
}
secrets_out, config_out = [], []
vals = {}
for raw in src.read_text(encoding="utf-8").splitlines():
    s = raw.strip()
    if not s or s.startswith("#") or "=" not in s:
        continue
    k, v = s.split("=", 1)
    k = k.strip()
    vals[k] = v
    if k in secret_keys:
        secrets_out.append(f"{k}={v}")
    elif k in config_keys:
        config_out.append(f"{k}={v}")

if "PROFILE_OS_MCP_BACKEND_BEARER" in vals:
    secrets_out.append(f"PROFILE_OS_BRIDGE_BEARER={vals['PROFILE_OS_MCP_BACKEND_BEARER']}")

sec_path = cfg / "secrets.env"
sec_path.write_text("\n".join(secrets_out) + "\n", encoding="utf-8")
os.chmod(sec_path, 0o640)

cfg_path = cfg / "config.env"
cfg_path.write_text("\n".join(config_out) + "\n", encoding="utf-8")
os.chmod(cfg_path, 0o644)
PY
  chown root:"$SVC_USER" "${CFG_DIR}/secrets.env"
  chmod 0640 "${CFG_DIR}/secrets.env"
  chown root:root "${CFG_DIR}/config.env"
  chmod 0644 "${CFG_DIR}/config.env"

  # Scoped identity file (0640 root:svc-companions — not world-readable)
  install -o root -g "$SVC_USER" -m 0640 /opt/profile-os-identity/quien_soy.md "${CFG_DIR}/identity.md"
  # Scoped GHCR read-only authfile
  install -o root -g "$SVC_USER" -m 0640 /etc/platform/services/companions-canary/registry-auth.json "${CFG_DIR}/registry-auth.json"

  # Runtime Unix socket dir with setgid bit
  cat >/etc/tmpfiles.d/platform-services.conf <<EOF
d /run/platform-services 0755 root root -
d /run/platform-services/companions-canary 2750 svc-companions-canary ${API_USER} -
d /run/platform-services/companions 2750 ${SVC_USER} ${API_USER} -
EOF
  systemd-tmpfiles --create /etc/tmpfiles.d/platform-services.conf
  chmod 2750 /run/platform-services/companions

  sync_prod_state
  write_quadlets 19000 19080 "http://127.0.0.1:19080/health" "http://127.0.0.1:19080/mcp"

  # Per-service deployer user unit
  cat >/etc/systemd/user/companions-deployer.service <<'EOF'
[Unit]
Description=Unprivileged rootless Podman deployer for companions
After=default.target

[Service]
Type=simple
Environment=PLATFORM_SERVICE_POLICY=/etc/platform/services/companions/policy.json
ExecStart=/usr/bin/python3 /usr/local/libexec/platform/service_deployer.py
Restart=always
RestartSec=2
UMask=0007

[Install]
WantedBy=default.target
EOF
  chown root:root /etc/systemd/user/companions-deployer.service
  chmod 0644 /etc/systemd/user/companions-deployer.service

  cd /
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user daemon-reload
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user enable --now companions-deployer.service

  # Add `companions` to root-owned API allowlist and restart API
  cat >/etc/platform/api/policy.json <<EOF
{
  "services": {
    "companions-canary": {
      "allowed_repo": "${REPO}",
      "socket_path": "/run/platform-services/companions-canary/deploy.sock"
    },
    "companions": {
      "allowed_repo": "${REPO}",
      "socket_path": "/run/platform-services/companions/deploy.sock"
    }
  }
}
EOF
  chown root:root /etc/platform/api/policy.json
  chmod 0644 /etc/platform/api/policy.json
  systemctl restart platform-release-api.service
  sleep 1
  ls -la /run/platform-services/companions/deploy.sock
  systemctl is-active platform-release-api.service
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user is-active companions-deployer.service
  echo "=== REHEARSAL SETUP READY ==="

elif [ "$MODE" = "cutover" ]; then
  echo "=== PHASE 2: LIVE PRODUCTION CUTOVER TO ROOTLESS PODMAN/QUADLET ==="
  SVC_UID=$(id -u "$SVC_USER")
  STAMP=$(date +%Y%m%d-%H%M%S)
  mkdir -p /root/backups

  echo "1. Archive pre-cutover safety backup"
  tar czf "/root/backups/pre-podman-cutover-data-${STAMP}.tar.gz" -C "$SRC_DATA" .
  tar czf "/root/backups/pre-podman-cutover-oauth-${STAMP}.tar.gz" -C "$SRC_OAUTH" .

  echo "2. Stop shadow Podman companions cleanly before port switch"
  cd /
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user stop companions-mcp.service companions-backend.service || true

  echo "3. Freeze old Docker profile-os-mcp-1 and profile-os-backend-1 (kept stopped for instant rollback)"
  docker stop profile-os-mcp-1 profile-os-backend-1

  echo "4. Final consistent SQLite + OAuth state sync (zero writes lost)"
  sync_prod_state

  echo "5. Switch Quadlet ports to 127.0.0.1:8000 / 127.0.0.1:8080 and live HTTPS verify URLs"
  write_quadlets 8000 8080 "https://rumbo.datacodemath.com/health" "https://rumbo.datacodemath.com/mcp"

  echo "6. Reload & start rootless Podman companions on live ports"
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user daemon-reload
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user restart companions-deployer.service
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user start companions-backend.service companions-mcp.service

  echo "7. Wait for live HTTPS health"
  for i in $(seq 1 30); do
    if curl -sf https://rumbo.datacodemath.com/health >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  curl -sf https://rumbo.datacodemath.com/health && echo ""

  echo "8. Update nightly /root/backup-profile-os.sh to back up Podman volume atomically"
  cp -a /root/backup-profile-os.sh "/root/backup-profile-os.sh.pre-podman-${STAMP}"
  cat >/root/backup-profile-os.sh <<'BKP'
#!/bin/bash
set -euo pipefail
STAMP=$(date +%Y%m%d-%H%M%S)
STAGE=$(mktemp -d /tmp/profile-os-backup.XXXXXX)
trap 'rm -rf "$STAGE"' EXIT
python3 - "$STAGE" <<'PY'
import pathlib, shutil, sqlite3, sys
stage = pathlib.Path(sys.argv[1])
src = pathlib.Path("/var/lib/platform/companions/data")
sconn = sqlite3.connect(f"file:{src / 'profile_os.db'}?mode=ro", uri=True)
dconn = sqlite3.connect(str(stage / "profile_os.db"))
try:
    sconn.backup(dconn)
    dconn.commit()
finally:
    dconn.close()
    sconn.close()
for sub in ("profiles", "shared_files"):
    if (src / sub).is_dir():
        shutil.copytree(src / sub, stage / sub)
PY
tar czf "/root/backups/profile-os-data-${STAMP}.tar.gz" -C "$STAGE" .
find /root/backups -name 'profile-os-data-*.tar.gz' -mtime +14 -delete
BKP
  chmod 0755 /root/backup-profile-os.sh

  echo "=== CUTOVER COMPLETE ==="

elif [ "$MODE" = "rollback-cutover" ]; then
  echo "=== ROLLING BACK TO OLD DOCKER profile-os ==="
  SVC_UID=$(id -u "$SVC_USER")
  cd /
  runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user stop companions-mcp.service companions-backend.service || true
  docker start profile-os-backend-1 profile-os-mcp-1
  sleep 3
  curl -sf https://rumbo.datacodemath.com/health && echo ""
  echo "=== ROLLBACK COMPLETE ==="
else
  echo "Usage: $0 {rehearse|cutover|rollback-cutover}" >&2
  exit 2
fi
