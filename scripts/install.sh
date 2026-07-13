#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
INSTALL_SERVICE=false
SERVICE_USER="${SUDO_USER:-${USER}}"

for argument in "$@"; do
  case "$argument" in
    --service) INSTALL_SERVICE=true ;;
    --help)
      echo "usage: $0 [--service]"
      exit 0
      ;;
    *)
      echo "unknown argument: $argument" >&2
      exit 2
      ;;
  esac
done

cd "$ROOT_DIR"
make install
if [[ ! -f .env ]]; then
  cp .env.example .env
  chmod 600 .env
  echo "created $ROOT_DIR/.env; fill secrets before running doctor or service"
fi

if [[ "$INSTALL_SERVICE" == true ]]; then
  escaped_root="${ROOT_DIR//\//\\/}"
  escaped_user="${SERVICE_USER//\//\\/}"
  rendered="$(mktemp)"
  trap 'rm -f -- "$rendered"' EXIT
  sed \
    -e "s/@INSTALL_DIR@/${escaped_root}/g" \
    -e "s/@SERVICE_USER@/${escaped_user}/g" \
    deploy/workflow-orchestrator.service >"$rendered"
  sudo install -m 0644 "$rendered" /etc/systemd/system/workflow-orchestrator.service
  sudo systemctl daemon-reload
  sudo systemctl enable workflow-orchestrator.service
  echo "installed workflow-orchestrator.service; run doctor before starting it"
fi

echo "installation complete"
echo "next: edit .env, then run ./scripts/doctor.sh"
