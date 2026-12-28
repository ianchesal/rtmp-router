#!/usr/bin/env python3
"""Network checks for `up`.

    netcheck.py silent HOST PORT...   fail unless every TCP port times out
    netcheck.py listen HOST           accept connections, and print the port
"""

import socket
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

TIMEOUT = 5


def probe(host, port, timeout):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return "open"
    except TimeoutError:
        return "timeout"
    except ConnectionRefusedError:
        return "refused"
    except OSError:
        return "error"


def silent(host, ports):
    """Whether no port gives any answer. Even a refusal shows that a server is there."""
    with ThreadPoolExecutor(len(ports)) as pool:
        results = list(pool.map(lambda port: probe(host, port, TIMEOUT), ports))
    answers = [(port, result) for port, result in zip(ports, results) if result != "timeout"]
    for port, result in answers:
        print(f"port {port}: {result}")
    return not answers


def accept_forever(server):
    while True:
        connection, _ = server.accept()
        connection.close()


def listen(host):
    server = socket.create_server((host, 0))
    port = server.getsockname()[1]
    acceptor = threading.Thread(target=accept_forever, args=(server,), daemon=True)
    acceptor.start()
    # Otherwise a listener nobody can reach would pass for a blocked server.
    if probe(host, port, TIMEOUT) != "open":
        sys.exit("error: the listener does not accept connections")
    print(port, flush=True)
    acceptor.join()


def main(args):
    match args:
        case ["silent", host, *ports] if ports:
            sys.exit(0 if silent(host, [int(port) for port in ports]) else 1)
        case ["listen", host]:
            listen(host)
        case _:
            sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
