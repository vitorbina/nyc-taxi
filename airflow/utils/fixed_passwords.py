"""
Pin the password of Airflow users whose password comes from the environment.

Airflow's simple auth manager keeps passwords in a JSON file on the state volume
(SIMPLE_AUTH_MANAGER_PASSWORDS_FILE). On start it keeps the users already in the
file and generates a random password for the missing ones. airflow-init runs this
before the other containers start, so the users listed here get the password from
.env instead (the public read-only "viewer" demo login), also on a server rebuilt
from scratch. A user whose variable is empty is left alone.

Usage (airflow-init): python -m utils.fixed_passwords
"""

import json
import os
from pathlib import Path

# Airflow username -> environment variable with its password
FIXED = {"viewer": "AIRFLOW_VIEWER_PASSWORD"}


def main() -> None:
    path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
    passwords = json.loads(path.read_text() or "{}") if path.exists() else {}
    for username, env in FIXED.items():
        password = os.environ.get(env)
        if not password:
            print(f"{username}: skipped ({env} is not set)")
            continue
        passwords[username] = password
        print(f"{username}: password set from {env}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(passwords) + "\n")


if __name__ == "__main__":
    main()
