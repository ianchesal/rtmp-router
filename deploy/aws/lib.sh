# shellcheck shell=bash
# Shared by up, push and down.

set -euo pipefail
# Without this, a failure inside $(...) can pass for an empty answer.
shopt -s inherit_errexit
umask 077
cd "$(dirname "${BASH_SOURCE[0]}")"

export AWS_PROFILE=rtmp-router AWS_REGION=us-east-1 AWS_PAGER=
# shellcheck disable=SC2034 # used by up and push
COMPOSE=/opt/rtmp-router/compose.yaml
INSTALL_FILES=/opt/rtmp-router/bin/install-files

die() {
  echo "error: $*" >&2
  exit 1
}

need() {
  local missing=() command
  for command in "$@"; do
    command -v "$command" >/dev/null || missing+=("$command")
  done
  ((${#missing[@]} == 0)) || die "not installed: ${missing[*]}"
}

# A sign-in lasts for 30 minutes without use, so it has often expired by the end of
# a show. `op` asks for the password itself, and prints a session token, which stays
# in this script's environment.
sign_in_to_1password() {
  local session
  op whoami >/dev/null 2>&1 && return
  echo "Signing in to 1Password"
  session=$(op signin) || die "could not sign in to 1Password"
  eval "$session"
}

load_tailscale_credentials() {
  TAILSCALE_OAUTH_CLIENT_ID=$(./routercfg.py read-secret TAILSCALE_OAUTH_CLIENT_ID)
  TAILSCALE_OAUTH_CLIENT_SECRET=$(./routercfg.py read-secret TAILSCALE_OAUTH_CLIENT_SECRET)
  export TAILSCALE_OAUTH_CLIENT_ID TAILSCALE_OAUTH_CLIENT_SECRET
}

# The IDs of our instances in any of the given states, such as "pending,running".
instances_in() {
  local found
  found=$(aws ec2 describe-instances --output json --filters \
    Name=tag:Project,Values=rtmp-router "Name=instance-state-name,Values=$1") || return
  jq -r '.Reservations[].Instances[].InstanceId' <<<"$found"
}

# Every instance but terminated ones, which AWS goes on listing for about an hour.
running_instance() {
  instances_in pending,running,stopping,stopped,shutting-down
}

# What is left of any server: in AWS under our tag, or in Terraform's state.
leftovers() {
  local tags volumes state=
  running_instance || return
  tags=$(aws ec2 describe-tags --output json --filters \
    Name=key,Values=Project Name=value,Values=rtmp-router) || return
  # AWS goes on listing the tags of these after they are deleted. A rule can't
  # outlive its security group, which is listed itself.
  jq -r '.Tags[] | select(.ResourceType | IN("instance", "volume", "security-group-rule") | not)
    | "\(.ResourceType) \(.ResourceId)"' <<<"$tags" || return
  volumes=$(aws ec2 describe-volumes --output json --filters \
    Name=tag:Project,Values=rtmp-router Name=status,Values=creating,available,in-use,error) || return
  jq -r '.Volumes[] | "volume \(.VolumeId)"' <<<"$volumes" || return
  if [[ -f terraform.tfstate ]]; then
    state=$(terraform state list) || return
  fi
  sed '/^data\./d; /^$/d' <<<"$state"
}

# By address, so that it also works without MagicDNS.
server_ip() {
  tailscale ip -4 rtmp-router
}

on_server() {
  tailscale ssh ubuntu@rtmp-router "$(printf '%q ' "$@")"
}

router_status() {
  local ip
  ip=$(server_ip) || return
  curl -sf --max-time 10 "http://$ip:8088/api/status"
}

# Sends the files which the given command prints as JSON. They hold stream keys,
# so they only pass through memory: printf is a builtin, with no argument list.
send_files() {
  local files
  files=$("$@") || return
  printf '%s' "$files" | on_server sudo "$INSTALL_FILES"
}

destroy_all() {
  # The address is required, but plays no part in destroying.
  terraform destroy -auto-approve -input=false -var home_ip=192.0.2.1
  ./tailnet.py remove-devices
  rm -f .up-complete
}
