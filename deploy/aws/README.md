# Running on AWS for a show

`./up` creates a small AWS server with the router on it, and `./down` destroys it. Your home connection then uploads one
stream instead of one per destination.

The server can only be reached through [Tailscale](https://tailscale.com), a private network between your own devices.
Its public address has one open port, Tailscale's own, and only for your home address. OBS still uses an `rtmp://` address,
but the stream crosses the internet encrypted.

You need a Linux machine to run the scripts from, called the **control machine** here. It can't be the OBS machine if that
runs Windows. The design and its reasons are in the
[spec](../../docs/superpowers/specs/2026-12-27-aws-deployment-design.md).

## On the day

1. `./up`. It takes a few minutes, tests itself, and ends with `Ready`.
2. Start OBS with the server `rtmp://rtmp-router:1935/live` and your ingest key.
3. Open `http://rtmp-router:8088/`, check that the ingest is `live`, and click **Enable** on each destination.
4. After the show, stop OBS and run `./down`.

To fix a stream key or add a destination during a show, change `config.toml`, `keys` or 1Password, then run `./push`.
Destinations which didn't change keep streaming. One on a port other than 443 or 1935 needs `extra_tcp_ports` in
`terraform.tfvars`, and a new server: `./down`, then `./up`.

If the router or the server restarts, every real destination is disabled again until you click Enable.

## If something goes wrong

| Problem | What to do |
|---|---|
| The server is lost during a show | Switch OBS to the router at home, and enable the destinations there. If the AWS router still answers, disable them there first |
| `up` failed | The server is left for you to look at, and costs money until you run `./down` |
| `up` says the server didn't get ready | Open the emergency console and read `/var/log/cloud-init-output.log` |
| Tailscale doesn't connect | AWS console → EC2 → the instance → Connect → Session Manager. This is the emergency console |
| `up` warns about a relay | Tailscale has no direct connection, so video may stutter. Check that your home address is the one `up` printed |
| Your home address changed | `./down`, then `./up`. If this machine's address isn't the one OBS uses, set it: `HOME_IP=203.0.113.10 ./up` |
| `down` refuses | The router is streaming or doesn't answer. `./down --force` destroys it anyway |
| You forgot `./down` | From 12 hours after launch, the server destroys itself once it has been idle for about half an hour. Run `./down` before the next `./up` |
| Terraform reports `UnauthorizedOperation` | The `rtmp-router` AWS user lacks an action. Add that one to `iam-policy.json` and to the user |

A shell on the server: `tailscale ssh ubuntu@rtmp-router`. The router's log:
`tailscale ssh ubuntu@rtmp-router sudo docker compose -f /opt/rtmp-router/compose.yaml logs`.

## First-time setup

### 1. Tailscale

1. Create an account, and install Tailscale on the OBS machine and the control machine. Sign in on both.
2. Replace the tailnet policy. **Don't skip this**: the default one lets the server reach your devices, and `up` would
   refuse to go on. The new one is the default, except that the server can't reach your devices, and that the scripts can
   log in to it.
   1. In the [admin console](https://console.tailscale.com/admin/acls), open **Access controls** and switch from the
      visual editor to the JSON editor.
   2. Replace everything there with [`tailnet-policy.hujson`](tailnet-policy.hujson).
   3. Replace every `you@example.com` with your Tailscale login, and save.
3. Create the credential which the scripts use to add the server to your tailnet, and to remove it again. The policy has
   to be saved first, as it defines the tag used here.
   1. Open **Settings → [Trust credentials](https://console.tailscale.com/admin/settings/trust-credentials)** and press
      **+ Credential**.
   2. On the **Settings** screen, choose **OAuth**, enter a description such as `rtmp-router`, and press **Continue**.
   3. On the **Scopes** screen, select **Write** for just these two, and add the tag `tag:rtmp-router` wherever it asks
      for tags:
      - **Devices → Core** (`devices:core`)
      - **Keys → Auth Keys** (`auth_keys`)
   4. Press **Generate credential**.
   5. Save the client ID and the client secret in 1Password **before you close the page**, as the secret can't be copied
      again later. "The control machine" below tells the scripts where they are, in `keys`.

### 2. AWS

Turn on MFA for your AWS login, as it guards the emergency console. Then, with your own administrator credentials:

```sh
# The role of the emergency console
aws iam create-role --role-name rtmp-router-console \
  --assume-role-policy-document file://console-role/trust.json
aws iam put-role-policy --role-name rtmp-router-console --policy-name console \
  --policy-document file://console-role/permissions.json
aws iam create-instance-profile --instance-profile-name rtmp-router-console
aws iam add-role-to-instance-profile --instance-profile-name rtmp-router-console \
  --role-name rtmp-router-console

# The user which the scripts work as
aws iam create-user --user-name rtmp-router
aws iam put-user-policy --user-name rtmp-router --policy-name deploy \
  --policy-document file://iam-policy.json
aws iam create-access-key --user-name rtmp-router   # shows the secret once
aws configure --profile rtmp-router                 # enter them here
```

In **Billing → Budgets**, create a monthly cost budget of $20 which emails you.

### 3. The control machine

1. Install `aws`, `curl`, `ffmpeg`, `jq`, `op`, `openssl`, Python 3.11 or later, and Terraform 1.7 or later.
2. Save an ingest key (`openssl rand -hex 16`) and your stream keys in 1Password.
3. In this folder:

   ```sh
   cp config.example.toml config.toml   # your destinations
   cp keys.example keys                 # where each key is in 1Password
   ```

   Git ignores both. For custom destinations on other ports, or to turn the emergency console off, also copy
   `terraform.tfvars.example` to `terraform.tfvars`.
4. On a machine without the 1Password desktop app, run `op account add` once. The scripts ask you to sign in to 1Password
   when they need to, so run them in a terminal.
5. Try it without a show: `./up`, stream to the `test` destination, `./down`.

`terraform.tfstate` appears here too. It is how `down` knows what to destroy, so don't delete it. If it is lost, `down`
lists what is left in AWS for you to delete by hand.

## Costs

About $3 for a month with 24 hours of streaming to two destinations at 6 Mbps, and $15 for three at 8 Mbps. Nearly all of
it is outbound data: estimated at $0.09 per GB after 100 free GB a month. An idle server costs about $0.60 a day.

## Before the first real show

None of these can be tested automatically. Tick them off in the
[spec](../../docs/superpowers/specs/2026-12-27-aws-deployment-design.md#testing), which explains each:

- a port scan from outside your home network gets no reply
- the OBS machine's connection is direct: `tailscale ping rtmp-router`
- the emergency console works
- a stream to `test` lasts as long as a show, without drops
- each real service accepts a stream from AWS, and tolerates a 30-second gap

## Development

```sh
terraform init -backend=false && terraform validate && terraform test
python3 -m unittest discover -s tests
shellcheck up down push lib.sh server/setup server/ready-check server/idle-shutdown
```

These need no accounts: `tests/stubs/fake.py` stands in for AWS, Tailscale, 1Password and the server.
