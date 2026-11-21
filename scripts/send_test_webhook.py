"""Send a signed GitHub-style webhook to a local relay.

Example:
    python scripts/send_test_webhook.py --secret dev-secret --delivery-id demo-1
"""

import argparse
import json
import pathlib
import sys
import uuid

import requests

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from app.security import sign_body  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", default="http://127.0.0.1:5000/webhooks/github"
    )
    parser.add_argument("--secret", default="dev-secret")
    parser.add_argument("--delivery-id", default=f"demo-{uuid.uuid4()}")
    parser.add_argument("--event", default="push")
    args = parser.parse_args()

    payload = {
        "zen": "Keep it logically awesome.",
        "ref": "refs/heads/main",
        "repository": {"full_name": "octocat/hello-world"},
        "sender": {"login": "octocat"},
        "relay_demo": True,
    }
    body = json.dumps(payload, separators=(",", ":")).encode()
    headers = {
        "Content-Type": "application/json",
        "X-GitHub-Event": args.event,
        "X-GitHub-Delivery": args.delivery_id,
        "X-Hub-Signature-256": sign_body(args.secret, body),
        "User-Agent": "GitHub-Hookshot/demo",
    }

    response = requests.post(args.url, data=body, headers=headers, timeout=10)
    print(f"HTTP {response.status_code}")
    print(response.text)


if __name__ == "__main__":
    main()
