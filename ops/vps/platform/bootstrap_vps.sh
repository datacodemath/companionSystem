#!/usr/bin/env bash
# One-time root bootstrap for the locked image-only Companions canary platform.
# Safe & idempotent: does NOT modify production Docker containers, volumes,
# /opt/profile-os, or live rumbo.datacodemath.com routes.
set -euo pipefail

SVC_USER="svc-companions-canary"
API_USER="platform-api"
REPO="ghcr.io/andresmejiaro/companions-platform"

echo "=== 1. Create dedicated unprivileged OS users ==="
if ! id -u "$API_USER" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin "$API_USER"
fi

if ! id -u "$SVC_USER" >/dev/null 2>&1; then
  useradd --create-home --shell /usr/sbin/nologin "$SVC_USER"
fi

# Ensure subuid/subgid ranges exist for rootless Podman
if ! grep -q "^${SVC_USER}:" /etc/subuid; then
  usermod --add-subuids 300000-365535 --add-subgids 300000-365535 "$SVC_USER"
fi

# Explicitly verify neither user has docker group or sudo
gpasswd -d "$SVC_USER" docker >/dev/null 2>&1 || true
gpasswd -d "$API_USER" docker >/dev/null 2>&1 || true

SVC_UID=$(id -u "$SVC_USER")
SVC_GID=$(id -g "$SVC_USER")
API_GID=$(id -g "$API_USER")
echo "SVC_USER=$SVC_USER (uid=$SVC_UID) API_USER=$API_USER (gid=$API_GID)"

echo "=== 2. Enable systemd linger & user manager for $SVC_USER ==="
loginctl enable-linger "$SVC_USER"
systemctl start "user@${SVC_UID}.service"

echo "=== 3. Create locked root-owned config & per-service data dirs ==="
install -d -o root -g root -m 0755 /usr/local/libexec/platform
install -d -o root -g root -m 0755 /etc/platform
install -d -o root -g "$API_USER" -m 0750 /etc/platform/api
install -d -o root -g root -m 0755 /etc/platform/services
install -d -o root -g "$SVC_USER" -m 0750 /etc/platform/services/companions-canary

install -d -o root -g root -m 0755 /var/lib/platform
install -d -o "$API_USER" -g "$API_USER" -m 0750 /var/lib/platform/receipts
install -d -o "$SVC_USER" -g "$SVC_USER" -m 0750 /var/lib/platform/companions-canary
install -d -o "$SVC_USER" -g "$SVC_USER" -m 0700 /var/lib/platform/companions-canary/data
install -d -o "$SVC_USER" -g "$SVC_USER" -m 0700 /var/lib/platform/companions-canary/oauth-state
install -d -o "$SVC_USER" -g "$SVC_USER" -m 0700 /var/lib/platform/companions-canary/state

# Runtime Unix socket directory managed by systemd-tmpfiles
cat >/etc/tmpfiles.d/platform-services.conf <<EOF
d /run/platform-services 0755 root root -
d /run/platform-services/companions-canary 2750 ${SVC_USER} ${API_USER} -
EOF
systemd-tmpfiles --create /etc/tmpfiles.d/platform-services.conf
chmod 2750 /run/platform-services/companions-canary

echo "=== 4. Install platform executables (root-owned, read-only to services) ==="
install -o root -g root -m 0755 /tmp/platform-bootstrap/platform_api.py /usr/local/libexec/platform/platform_api.py
install -o root -g root -m 0755 /tmp/platform-bootstrap/service_deployer.py /usr/local/libexec/platform/service_deployer.py

echo "=== 5. Generate synthetic canary secrets & deploy API token (never touches prod) ==="
if [ ! -f /etc/platform/api/api.env ]; then
  DEPLOY_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  cat >/etc/platform/api/api.env <<EOF
PLATFORM_API_HOST=127.0.0.1
PLATFORM_API_PORT=18443
PLATFORM_POLICY_PATH=/etc/platform/api/policy.json
PLATFORM_RECEIPTS_DIR=/var/lib/platform/receipts
PLATFORM_DEPLOY_TOKEN=${DEPLOY_TOKEN}
EOF
  chown root:"$API_USER" /etc/platform/api/api.env
  chmod 0640 /etc/platform/api/api.env
fi

if [ ! -f /etc/platform/services/companions-canary/secrets.env ]; then
  BRIDGE_BEARER=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  CONNECTOR_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  OAUTH_KEY=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  CLOSEOUT_KEY=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  cat >/etc/platform/services/companions-canary/secrets.env <<EOF
PROFILE_OS_MCP_BACKEND_BEARER=${BRIDGE_BEARER}
PROFILE_OS_BRIDGE_BEARER=${BRIDGE_BEARER}
MCP_CONNECTOR_TOKEN=${CONNECTOR_TOKEN}
MCP_CONNECTOR_TOKENS=${CONNECTOR_TOKEN}
MCP_OAUTH_SIGNING_KEY=${OAUTH_KEY}
MCP_CLOSEOUT_SIGNING_KEY=${CLOSEOUT_KEY}
EOF
  chown root:"$SVC_USER" /etc/platform/services/companions-canary/secrets.env
  chmod 0640 /etc/platform/services/companions-canary/secrets.env
fi

cat >/etc/platform/services/companions-canary/identity.md <<'EOF'
# Synthetic Canary Identity
This is an isolated rootless Podman/Quadlet canary instance.
It holds synthetic data only and has zero access to production Companions state.
EOF
chown root:root /etc/platform/services/companions-canary/identity.md
chmod 0644 /etc/platform/services/companions-canary/identity.md

echo "=== 6. Write root-owned immutable policy files ==="
cat >/etc/platform/api/policy.json <<EOF
{
  "services": {
    "companions-canary": {
      "allowed_repo": "${REPO}",
      "socket_path": "/run/platform-services/companions-canary/deploy.sock"
    }
  }
}
EOF
chown root:root /etc/platform/api/policy.json
chmod 0644 /etc/platform/api/policy.json

cat >/etc/platform/services/companions-canary/policy.json <<EOF
{
  "service": "companions-canary",
  "allowed_repo": "${REPO}",
  "socket_path": "/run/platform-services/companions-canary/deploy.sock",
  "state_file": "/var/lib/platform/companions-canary/state/current-release.json",
  "authfile": "/etc/platform/services/companions-canary/registry-auth.json",
  "secrets_env_file": "/etc/platform/services/companions-canary/secrets.env",
  "identity_file": "/etc/platform/services/companions-canary/identity.md",
  "active_tag": "localhost/platform-companions-canary:active",
  "backend_unit": "companions-canary-backend.service",
  "mcp_unit": "companions-canary-mcp.service",
  "canary_backend_port": 18100,
  "canary_mcp_port": 18180,
  "live_health_url": "https://rumbo.datacodemath.com/_canary/companions/health",
  "live_mcp_url": "https://rumbo.datacodemath.com/_canary/companions/mcp",
  "startup_timeout_seconds": 45
}
EOF
chown root:root /etc/platform/services/companions-canary/policy.json
chmod 0644 /etc/platform/services/companions-canary/policy.json

echo "=== 7. Write root-owned immutable Quadlet units for $SVC_USER ==="
QUADLET_DIR="/etc/containers/systemd/users/${SVC_UID}"
install -d -o root -g root -m 0755 /etc/containers/systemd/users
install -d -o root -g root -m 0755 "$QUADLET_DIR"

cat >"${QUADLET_DIR}/companions-canary.network" <<'EOF'
[Unit]
Description=Isolated rootless Podman network for companions-canary

[Network]
NetworkName=companions-canary-net
EOF

cat >"${QUADLET_DIR}/companions-canary-backend.container" <<'EOF'
[Unit]
Description=Companions Canary Backend (rootless Podman Quadlet)
After=network-online.target

[Container]
Image=localhost/platform-companions-canary:active
ContainerName=companions-canary-backend
Network=companions-canary.network
UserNS=keep-id
ReadOnly=true
Tmpfs=/tmp:rw,noexec,nosuid,size=64m
DropCapability=ALL
NoNewPrivileges=true
PidsLimit=128
PodmanArgs=--memory=512m --cpus=1.0
EnvironmentFile=/etc/platform/services/companions-canary/secrets.env
Environment=PYTHONDONTWRITEBYTECODE=1
Environment=PROFILE_OS_DATA_DIR=/app/data
Environment=PROFILE_OS_AUTH_ENABLED=1
Environment=PROFILE_OS_READ_ONLY=0
Environment=PROFILE_OS_SEED_DEMO_PROFILES=1
Environment=PROFILE_OS_MCP_BACKEND_PROFILES=*
Environment=PROFILE_OS_IDENTITY_FILE=/app/identity.md
Volume=/var/lib/platform/companions-canary/data:/app/data:rw
Volume=/etc/platform/services/companions-canary/identity.md:/app/identity.md:ro
PublishPort=127.0.0.1:18000:8000
Exec=/bin/sh -c 'python -m profile_os.bootstrap_bridge --data-dir /app/data --secret "$PROFILE_OS_MCP_BACKEND_BEARER" --profiles "*" && uvicorn profile_os.api:app --host 0.0.0.0 --port 8000'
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

cat >"${QUADLET_DIR}/companions-canary-mcp.container" <<'EOF'
[Unit]
Description=Companions Canary MCP (rootless Podman Quadlet)
After=companions-canary-backend.service
Requires=companions-canary-backend.service

[Container]
Image=localhost/platform-companions-canary:active
ContainerName=companions-canary-mcp
Network=companions-canary.network
UserNS=keep-id
ReadOnly=true
Tmpfs=/tmp:rw,noexec,nosuid,size=64m
DropCapability=ALL
NoNewPrivileges=true
PidsLimit=128
PodmanArgs=--memory=512m --cpus=1.0
EnvironmentFile=/etc/platform/services/companions-canary/secrets.env
Environment=PYTHONDONTWRITEBYTECODE=1
Environment=PROFILE_OS_BRIDGE_BASE_URL=http://companions-canary-backend:8000
Environment=MCP_PUBLIC_BASE_URL=https://rumbo.datacodemath.com/_canary/companions
Environment=MCP_ALLOWED_ORIGINS=https://claude.ai,https://*.claude.ai
Environment=MCP_OAUTH_ALLOWED_REDIRECT_HOSTS=claude.ai,*.claude.ai
Environment=MCP_AUTH_REQUIRED=1
Environment=MCP_OMIT_OUTPUT_SCHEMAS=1
Environment=MCP_OAUTH_STATE_FILE=/app/oauth-state/clients.json
Environment=MCP_CLOSEOUT_CODE_STATE_FILE=/app/oauth-state/closeout-codes.sqlite3
Volume=/var/lib/platform/companions-canary/oauth-state:/app/oauth-state:rw
PublishPort=127.0.0.1:18080:8080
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

chown root:root "${QUADLET_DIR}"/*
chmod 0644 "${QUADLET_DIR}"/*

echo "=== 8. Install systemd units for per-service deployer and release API ==="
# Per-service deployer runs as SVC_USER inside its own user systemd manager (zero root!)
USER_UNIT_DIR="/etc/systemd/user"
install -d -o root -g root -m 0755 "$USER_UNIT_DIR"
cat >"${USER_UNIT_DIR}/companions-canary-deployer.service" <<'EOF'
[Unit]
Description=Unprivileged rootless Podman deployer for companions-canary
After=default.target

[Service]
Type=simple
Environment=PLATFORM_SERVICE_POLICY=/etc/platform/services/companions-canary/policy.json
ExecStart=/usr/bin/python3 /usr/local/libexec/platform/service_deployer.py
Restart=always
RestartSec=2
UMask=0007

[Install]
WantedBy=default.target
EOF
chown root:root "${USER_UNIT_DIR}/companions-canary-deployer.service"
chmod 0644 "${USER_UNIT_DIR}/companions-canary-deployer.service"

# Reload SVC_USER's systemd manager and enable+start the deployer daemon
runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user daemon-reload
runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user enable --now companions-canary-deployer.service

# Release API runs as platform-api system user (locked down, zero Podman/Docker/service-secret access)
cat >/etc/systemd/system/platform-release-api.service <<EOF
[Unit]
Description=Locked Image-Only Platform Release API
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${API_USER}
Group=${API_USER}
EnvironmentFile=/etc/platform/api/api.env
ExecStart=/usr/bin/python3 /usr/local/libexec/platform/platform_api.py
Restart=always
RestartSec=2
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true
MemoryMax=128M
TasksMax=64
ReadWritePaths=/var/lib/platform/receipts

[Install]
WantedBy=multi-user.target
EOF
chown root:root /etc/systemd/system/platform-release-api.service
chmod 0644 /etc/systemd/system/platform-release-api.service

systemctl daemon-reload
systemctl enable --now platform-release-api.service

echo "=== 9. Verify Quadlet generation & services ==="
runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user list-unit-files 'companions-canary*' --no-pager || true
systemctl is-active platform-release-api.service
runuser -u "$SVC_USER" -- env XDG_RUNTIME_DIR="/run/user/${SVC_UID}" DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/${SVC_UID}/bus" systemctl --user is-active companions-canary-deployer.service
ls -la /run/platform-services/companions-canary/deploy.sock
curl -sf http://127.0.0.1:18443/v1/health
echo ""
echo "=== BOOTSTRAP COMPLETE ==="
