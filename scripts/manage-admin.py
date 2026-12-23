#!/usr/bin/env python3

import getpass
import json
import secrets
import subprocess
import sys
import uuid

from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE_URL = "http://127.0.0.1:8093"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(method, path, body=None, token=None):

    headers = {
        "Content-Type": "application/json"
    }

    if token:
        headers["Authorization"] = f"Bearer {token}"

    data = (
        json.dumps(body).encode()
        if body is not None
        else None
    )

    req = Request(
        BASE_URL + path,
        data=data,
        headers=headers,
        method=method
    )

    try:
        with urlopen(req, timeout=20) as response:

            raw = response.read()

            return (
                response.status,
                json.loads(raw) if raw else {}
            )

    except HTTPError as error:
        return error.code, {}


def database(sql, **variables):

    command = [
        "docker", "compose", "exec", "-T",
        "postgres",
        "psql",
        "-X", "-qAt",
        "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_user",
        "-d", "taskmesh"
    ]

    for name, value in variables.items():
        command.extend([
            "-v", f"{name}={value}"
        ])

    result = subprocess.run(
        command,
        input=sql,
        text=True,
        capture_output=True,
        check=True
    )

    return result.stdout.strip()


def login(email, password):

    status, response = request(
        "POST",
        "/api/auth/login",
        {
            "email": email,
            "password": password
        }
    )

    require(
        status == 200,
        f"Login failed: HTTP {status}"
    )

    return response


def bootstrap():

    print("===== Initial Administrator Provisioning =====")

    admin_count = database("""
        SELECT COUNT(*)
        FROM app_users
        WHERE role = 'ADMIN';
    """)

    require(
        admin_count == "0",
        "An administrator already exists. "
        "Bootstrap is disabled."
    )

    email = input(
        "Administrator email: "
    ).strip().lower()

    full_name = input(
        "Administrator full name: "
    ).strip()

    password = getpass.getpass(
        "Administrator password: "
    )

    confirmation = getpass.getpass(
        "Confirm password: "
    )

    require(
        password == confirmation,
        "Passwords do not match"
    )

    require(
        len(password) >= 16
        and len(password.encode("utf-8")) <= 72
        and "\0" not in password,
        "Use at least 16 characters "
        "and no more than 72 UTF-8 bytes"
    )

    require(
        len(full_name) >= 2,
        "Full name is required"
    )

    status, user = request(
        "POST",
        "/api/auth/register",
        {
            "email": email,
            "fullName": full_name,
            "password": password
        }
    )

    require(
        status == 201,
        f"Account registration failed: HTTP {status}. "
        "Use an unregistered email address."
    )

    require(
        user["role"] == "VIEWER",
        "Unexpected registration role"
    )

    user_id = int(user["id"])

    print("PASS: Account registered securely")

    registered = login(email, password)

    require(
        registered["user"]["id"] == user_id,
        "Account identity mismatch"
    )

    print("PASS: Account credentials verified")

    promoted = database("""
        BEGIN;

        LOCK TABLE app_users
        IN SHARE ROW EXCLUSIVE MODE;

        UPDATE app_users
        SET role = 'ADMIN',
            version = version + 1,
            updated_at = clock_timestamp()
        WHERE id = :'account_id'::bigint
          AND email = :'account_email'
          AND role = 'VIEWER'
          AND enabled = TRUE
          AND NOT EXISTS (
              SELECT 1
              FROM app_users
              WHERE role = 'ADMIN'
          )
        RETURNING id;

        COMMIT;
    """, account_id=user_id, account_email=email)

    require(
        promoted == str(user_id),
        "Administrator promotion failed. "
        f"The registered account may remain a VIEWER: {email}"
    )

    authenticated = login(email, password)

    require(
        authenticated["user"]["role"] == "ADMIN",
        "Administrator role verification failed"
    )

    status, _ = request(
        "GET",
        "/api/admin/users",
        token=authenticated["accessToken"]
    )

    require(
        status == 200,
        f"Administrator authorization failed: HTTP {status}"
    )

    print("PASS: Initial administrator provisioned")
    print("PASS: Administrator login — HTTP 200")
    print("PASS: Administrator API access — HTTP 200")

    print()
    print("Administrator ID:", user_id)
    print("Administrator email:", email)
    print("Role: ADMIN")
    print("RESULT: ADMINISTRATOR PROVISIONING SUCCESSFUL")


def verify():

    print("===== Role-Based Access Verification =====")

    admin_email = input(
        "Administrator email: "
    ).strip().lower()

    admin_password = getpass.getpass(
        "Administrator password: "
    )

    admin = login(admin_email, admin_password)

    require(
        admin["user"]["role"] == "ADMIN",
        "Administrator account required"
    )

    admin_token = admin["accessToken"]

    print("PASS: Administrator authenticated")

    email = f"rbac-{uuid.uuid4().hex}@taskmesh.test"
    password = secrets.token_urlsafe(24)

    status, account = request(
        "POST",
        "/api/auth/register",
        {
            "email": email,
            "fullName": "RBAC Verification User",
            "password": password
        }
    )

    require(status == 201, f"Registration: HTTP {status}")

    user_id = int(account["id"])

    print("Temporary verification account:", email)

    require(
        account["role"] == "VIEWER",
        "Default role must be VIEWER"
    )

    print("PASS: New account defaults to VIEWER")

    viewer = login(email, password)
    viewer_token = viewer["accessToken"]

    status, _ = request(
        "GET",
        "/api/admin/users",
        token=viewer_token
    )

    require(status == 403, f"Viewer access: HTTP {status}")

    print("PASS: VIEWER administrator access denied — HTTP 403")

    status, _ = request(
        "GET",
        "/api/admin/users",
        token=admin_token
    )

    require(status == 200, f"Admin access: HTTP {status}")

    print("PASS: ADMIN can list users — HTTP 200")

    def get_account():

        status, response = request(
            "GET",
            f"/api/admin/users/{user_id}",
            token=admin_token
        )

        require(
            status == 200,
            f"User retrieval failed: HTTP {status}"
        )

        require(
            "passwordHash" not in response,
            "Password hash exposed"
        )

        return response

    def update_access(role, enabled):

        current = get_account()

        status, updated = request(
            "PUT",
            f"/api/admin/users/{user_id}/access",
            {
                "role": role,
                "enabled": enabled,
                "expectedVersion": current["version"]
            },
            token=admin_token
        )

        require(
            status == 200,
            f"Access update failed: HTTP {status}"
        )

        require(
            updated["role"] == role
            and updated["enabled"] == enabled,
            "Unexpected account access state"
        )

        return updated

    current = get_account()

    require(
        current["role"] == "VIEWER",
        "Unexpected account role"
    )

    print("PASS: ADMIN can retrieve user details")

    update_access("OPERATOR", True)

    print("PASS: ADMIN promoted VIEWER to OPERATOR")

    status, profile = request(
        "GET",
        "/api/users/me",
        token=viewer_token
    )

    require(
        status == 200
        and profile["role"] == "OPERATOR",
        "Current role lookup failed"
    )

    print("PASS: Existing JWT reflects current database role")

    status, _ = request(
        "GET",
        "/api/admin/users",
        token=viewer_token
    )

    require(status == 403, f"Operator access: HTTP {status}")

    print("PASS: OPERATOR administrator access denied — HTTP 403")

    update_access("OPERATOR", False)

    print("PASS: ADMIN disabled account")

    status, _ = request(
        "GET",
        "/api/users/me",
        token=viewer_token
    )

    require(status == 401, f"Disabled token: HTTP {status}")

    print("PASS: Disabled account token rejected — HTTP 401")

    status, _ = request(
        "POST",
        "/api/auth/login",
        {
            "email": email,
            "password": password
        }
    )

    require(status == 401, f"Disabled login: HTTP {status}")

    print("PASS: Disabled account login rejected — HTTP 401")

    update_access("VIEWER", True)

    print("PASS: ADMIN re-enabled account")

    restored = login(email, password)

    require(
        restored["user"]["role"] == "VIEWER",
        "Restored account role mismatch"
    )

    print("PASS: Restored account can authenticate")

    removed = database("""
        DELETE FROM app_users
        WHERE id = :'account_id'::bigint
          AND email = :'account_email'
          AND full_name = 'RBAC Verification User'
          AND role = 'VIEWER'
        RETURNING id;
    """, account_id=user_id, account_email=email)

    require(
        removed == str(user_id),
        "Temporary account cleanup failed"
    )

    print("PASS: Temporary verification account removed")

    print()
    print("RESULT: ALL RBAC CHECKS PASSED")


if __name__ == "__main__":

    try:

        if len(sys.argv) != 2:
            print("Usage: manage-admin.py bootstrap|verify")
            sys.exit(1)

        if sys.argv[1] == "bootstrap":
            bootstrap()

        elif sys.argv[1] == "verify":
            verify()

        else:
            raise RuntimeError("Unknown operation")

    except Exception as error:

        print(f"FAILED: {error}", file=sys.stderr)
        sys.exit(1)
