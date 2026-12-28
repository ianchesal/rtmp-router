#!/usr/bin/env python3
"""Removes old servers from the tailnet.

    tailnet.py remove-devices

A new server is otherwise named rtmp-router-1, where OBS doesn't look for it.
Uses the OAuth client in TAILSCALE_OAUTH_CLIENT_ID and TAILSCALE_OAUTH_CLIENT_SECRET.
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.tailscale.com"
HOSTNAME = "rtmp-router"
TAG = "tag:rtmp-router"


class ApiError(Exception):
    """Holds the request and status only, as a reply could repeat a secret."""


def call(method, url, token=None, form=None):
    data = urllib.parse.urlencode(form).encode() if form else None
    request = urllib.request.Request(url, data=data, method=method)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    path = urllib.parse.urlsplit(url).path
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            body = response.read()
    except urllib.error.HTTPError as error:
        error.close()
        raise ApiError(f"Tailscale API: {method} {path} returned {error.code}") from None
    except OSError:
        raise ApiError(f"Tailscale API: {method} {path} got no answer") from None
    return json.loads(body) if body else None


def remove_devices(base_url, client_id, client_secret):
    """Removes each device with both our name and our tag, and returns how many."""
    form = {"client_id": client_id, "client_secret": client_secret}
    token = call("POST", f"{base_url}/api/v2/oauth/token", form=form)["access_token"]
    devices = call("GET", f"{base_url}/api/v2/tailnet/-/devices", token)["devices"]
    old = [d for d in devices if d["hostname"] == HOSTNAME and TAG in d.get("tags", [])]
    for device in old:
        call("DELETE", f"{base_url}/api/v2/device/{device['id']}", token)
    return len(old)


def main(args):
    if args != ["remove-devices"]:
        sys.exit(__doc__)
    try:
        count = remove_devices(
            API,
            os.environ["TAILSCALE_OAUTH_CLIENT_ID"],
            os.environ["TAILSCALE_OAUTH_CLIENT_SECRET"],
        )
    except ApiError as error:
        sys.exit(f"error: {error}")
    print(f"removed {count} old device(s) from the tailnet")


if __name__ == "__main__":
    main(sys.argv[1:])
