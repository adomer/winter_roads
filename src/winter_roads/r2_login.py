"""Save the R2 token in this computer's credential store: python -m winter_roads.r2_login

On Windows that is Credential Manager. Nothing is written to a file in the project.
"""

import json
import os
import re
from getpass import getpass
from typing import Any

import boto3
import keyring
from botocore.exceptions import BotoCoreError, ClientError
from keyring.errors import NoKeyringError

SERVICE = "winter-roads"
ENTRY = "r2"
NAMES = ("R2_BUCKET", "R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY")


def load_login() -> dict[str, str] | None:
    """Environment variables if R2_BUCKET is set, otherwise the saved login, if any."""
    if os.environ.get("R2_BUCKET"):
        return {name: os.environ[name] for name in NAMES}
    try:
        saved = keyring.get_password(SERVICE, ENTRY)
    except NoKeyringError:  # for example, a Linux server or CI
        return None
    return json.loads(saved) if saved else None


def connect(login: dict[str, str]) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=f"https://{login['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=login["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=login["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def account_id(text: str) -> str:
    """Accept the ID alone, or the whole S3 endpoint address that contains it."""
    match = re.search(r"[0-9a-f]{32}", text.lower())
    if not match:
        raise SystemExit("That has no account ID in it. Expected 32 letters and digits.")
    return match[0]


def main() -> None:
    login = {
        "R2_BUCKET": input("Bucket [winter-roads-raw]: ").strip() or "winter-roads-raw",
        "R2_ACCOUNT_ID": account_id(input("Account ID or S3 endpoint address: ")),
        "R2_ACCESS_KEY_ID": input("Access Key ID: ").strip(),
        "R2_SECRET_ACCESS_KEY": getpass("Secret Access Key (stays hidden as you paste): ").strip(),
    }
    try:
        connect(login).list_objects_v2(Bucket=login["R2_BUCKET"], MaxKeys=1)
    except (BotoCoreError, ClientError, ValueError) as error:
        raise SystemExit(f"Nothing was saved, because Cloudflare refused it: {error}") from None
    keyring.set_password(SERVICE, ENTRY, json.dumps(login))
    print("It works, and it is saved. Dagster will read from R2 the next time it starts.")


if __name__ == "__main__":
    main()
