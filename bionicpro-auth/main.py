import os
import secrets
import hashlib
import base64
import json
import time
import logging
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import Dict, Optional

import boto3
from botocore.exceptions import ClientError
import psycopg2
import psycopg2.extras
import requests
from cryptography.fernet import Fernet
from fastapi import FastAPI, Cookie, Response, Query
from fastapi.responses import RedirectResponse, JSONResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

# config
KEYCLOAK_INTERNAL_URL = os.getenv("KEYCLOAK_INTERNAL_URL", "http://keycloak:8080")
KEYCLOAK_BROWSER_URL = os.getenv("KEYCLOAK_BROWSER_URL", "http://localhost:8080")
REALM = os.getenv("KEYCLOAK_REALM", "reports-realm")
CLIENT_ID = os.getenv("KEYCLOAK_CLIENT_ID", "bionicpro-auth")
CLIENT_SECRET = os.getenv("KEYCLOAK_CLIENT_SECRET", "bionicpro-auth-secret")
FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:3000")
REDIRECT_URI = os.getenv("REDIRECT_URI", "http://localhost:3000/auth/callback")
SESSION_MAX_AGE = int(os.getenv("SESSION_MAX_AGE", "1800"))

DB_HOST = os.getenv("DB_HOST", "bionicpro-db")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "bionicpro")
DB_USER = os.getenv("DB_USER", "bionicpro_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "bionicpro_password")

OLAP_DB_HOST = os.getenv("OLAP_DB_HOST", "olap-db")
OLAP_DB_PORT = os.getenv("OLAP_DB_PORT", "5432")
OLAP_DB_NAME = os.getenv("OLAP_DB_NAME", "olap")
OLAP_DB_USER = os.getenv("OLAP_DB_USER", "olap_user")
OLAP_DB_PASSWORD = os.getenv("OLAP_DB_PASSWORD", "olap_password")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minio_user")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minio_password")
S3_BUCKET = os.getenv("S3_BUCKET", "reports")
CDN_URL = os.getenv("CDN_URL", "http://localhost:9090")

TOKEN_URL = f"{KEYCLOAK_INTERNAL_URL}/realms/{REALM}/protocol/openid-connect/token"
AUTH_URL = f"{KEYCLOAK_BROWSER_URL}/realms/{REALM}/protocol/openid-connect/auth"
LOGOUT_URL = f"{KEYCLOAK_BROWSER_URL}/realms/{REALM}/protocol/openid-connect/logout"
USERINFO_URL = f"{KEYCLOAK_INTERNAL_URL}/realms/{REALM}/protocol/openid-connect/userinfo"

# fernet key lives in process memory only
_fernet = Fernet(Fernet.generate_key())


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )


def _init_s3():
    client = _s3()
    try:
        client.head_bucket(Bucket=S3_BUCKET)
    except ClientError:
        client.create_bucket(Bucket=S3_BUCKET)
        policy = json.dumps({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": ["*"]},
                "Action": ["s3:GetObject"],
                "Resource": [f"arn:aws:s3:::{S3_BUCKET}/*"],
            }],
        })
        client.put_bucket_policy(Bucket=S3_BUCKET, Policy=policy)
        logger.info("S3 bucket '%s' created", S3_BUCKET)


def _s3_key(username: str) -> str:
    return f"{username}/latest.json"


def _s3_exists(username: str) -> bool:
    try:
        _s3().head_object(Bucket=S3_BUCKET, Key=_s3_key(username))
        return True
    except ClientError:
        return False


def _s3_upload(username: str, report: dict):
    _s3().put_object(
        Bucket=S3_BUCKET,
        Key=_s3_key(username),
        Body=json.dumps(report),
        ContentType="application/json",
    )


def _db_connect():
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
    )


def _olap_connect():
    return psycopg2.connect(
        host=OLAP_DB_HOST, port=OLAP_DB_PORT, dbname=OLAP_DB_NAME,
        user=OLAP_DB_USER, password=OLAP_DB_PASSWORD,
    )


def _get_report(username: str) -> Optional[dict]:
    try:
        conn = _olap_connect()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT
                    report_date,
                    username,
                    first_name,
                    last_name,
                    email,
                    prosthesis_model,
                    purchase_date,
                    warranty_until,
                    total_movements,
                    ROUND(avg_battery_level::numeric, 1) AS avg_battery_level,
                    ROUND(avg_load_kg::numeric, 2)       AS avg_load_kg,
                    ROUND(total_usage_minutes::numeric, 1) AS total_usage_minutes,
                    generated_at
                FROM user_reports
                WHERE username = %s
                ORDER BY report_date DESC
                LIMIT 1
            """, (username,))
            row = cur.fetchone()
        conn.close()
        if row is None:
            return None
        result = dict(row)
        # convert non-serializable types
        for key in ("report_date", "purchase_date", "warranty_until"):
            if result.get(key) is not None:
                result[key] = result[key].isoformat()
        if result.get("generated_at") is not None:
            result["generated_at"] = result["generated_at"].isoformat()
        for key in ("avg_battery_level", "avg_load_kg", "total_usage_minutes"):
            if result.get(key) is not None:
                result[key] = float(result[key])
        return result
    except Exception as e:
        logger.error("Failed to fetch report for %s: %s", username, e)
        return None


def _init_db():
    for attempt in range(10):
        try:
            conn = _db_connect()
            with conn, conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS user_profiles (
                        username       VARCHAR(255) PRIMARY KEY,
                        email          VARCHAR(255),
                        first_name     VARCHAR(255),
                        last_name      VARCHAR(255),
                        yandex_id      VARCHAR(255),
                        yandex_login   VARCHAR(255),
                        yandex_avatar_id VARCHAR(255),
                        identity_provider VARCHAR(50) DEFAULT 'local',
                        updated_at     TIMESTAMP DEFAULT NOW()
                    )
                """)
            conn.close()
            logger.info("DB initialized")
            return
        except Exception as e:
            logger.warning("DB not ready (%s), retry %d/10...", e, attempt + 1)
            time.sleep(3)
    logger.error("Could not connect to DB after 10 attempts")


_init_db()

for _attempt in range(10):
    try:
        _init_s3()
        break
    except Exception as _e:
        logger.warning("S3 not ready (%s), retry %d/10...", _e, _attempt + 1)
        time.sleep(3)


def _save_profile(username: str, claims: dict, idp: str = "local"):
    try:
        conn = _db_connect()
        with conn, conn.cursor() as cur:
            cur.execute("""
                INSERT INTO user_profiles
                    (username, email, first_name, last_name,
                     yandex_id, yandex_login, yandex_avatar_id, identity_provider, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (username) DO UPDATE SET
                    email = EXCLUDED.email,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    yandex_id = EXCLUDED.yandex_id,
                    yandex_login = EXCLUDED.yandex_login,
                    yandex_avatar_id = EXCLUDED.yandex_avatar_id,
                    identity_provider = EXCLUDED.identity_provider,
                    updated_at = NOW()
            """, (
                username,
                claims.get("email"),
                claims.get("given_name") or claims.get("firstName"),
                claims.get("family_name") or claims.get("lastName"),
                claims.get("yandex_id"),
                claims.get("yandex_login"),
                claims.get("yandex_avatar_id"),
                idp,
            ))
        conn.close()
    except Exception as e:
        logger.error("Failed to save profile for %s: %s", username, e)


# in-memory stores
@dataclass
class SessionData:
    access_token: str
    encrypted_refresh: bytes
    expires_at: datetime
    username: str
    id_token: str = ""

sessions: Dict[str, SessionData] = {}
pending: Dict[str, str] = {}  # state -> code_verifier




def _pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode()).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
    return verifier, challenge


def _jwt_claims(token: str) -> dict:
    payload = token.split(".")[1]
    payload += "=" * (4 - len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload))


def _session_from_tokens(token_resp: dict) -> tuple[str, SessionData]:
    at = token_resp["access_token"]
    rt = token_resp["refresh_token"]
    exp = int(token_resp.get("expires_in", 120))
    username = _jwt_claims(at).get("preferred_username", "")
    session_id = secrets.token_urlsafe(32)
    data = SessionData(
        access_token=at,
        encrypted_refresh=_fernet.encrypt(rt.encode()),
        expires_at=datetime.utcnow() + timedelta(seconds=exp - 10),
        username=username,
        id_token=token_resp.get("id_token", ""),
    )
    sessions[session_id] = data
    return session_id, data


def _refresh(data: SessionData) -> bool:
    rt = _fernet.decrypt(data.encrypted_refresh).decode()
    resp = requests.post(TOKEN_URL, data={
        "grant_type": "refresh_token",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "refresh_token": rt,
    }, timeout=10)
    if not resp.ok:
        return False
    body = resp.json()
    exp = int(body.get("expires_in", 120))
    data.access_token = body["access_token"]
    data.encrypted_refresh = _fernet.encrypt(body["refresh_token"].encode())
    data.expires_at = datetime.utcnow() + timedelta(seconds=exp - 10)
    return True


def _resolve_session(session_id: str) -> Optional[SessionData]:
    data = sessions.get(session_id)
    if data is None:
        return None
    if datetime.utcnow() >= data.expires_at:
        if not _refresh(data):
            sessions.pop(session_id, None)
            return None
    return data


def _rotate(old_id: str) -> str:
    data = sessions.pop(old_id)
    new_id = secrets.token_urlsafe(32)
    sessions[new_id] = data
    return new_id


def _set_cookie(resp: Response, session_id: str):
    resp.set_cookie(
        key="session_id",
        value=session_id,
        max_age=SESSION_MAX_AGE,
        httponly=True,
        secure=True,
        samesite="lax",
        path="/",
    )


# endpoints

@app.get("/auth/login")
def login():
    verifier, challenge = _pkce_pair()
    state = secrets.token_urlsafe(16)
    pending[state] = verifier
    import urllib.parse
    params = urllib.parse.urlencode({
        "response_type": "code",
        "client_id": CLIENT_ID,
        "redirect_uri": REDIRECT_URI,
        "scope": "openid profile email",
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    })
    return RedirectResponse(f"{AUTH_URL}?{params}")


@app.get("/auth/callback")
def callback(code: str, state: str):
    verifier = pending.pop(state, None)
    if not verifier:
        return Response("Invalid state", status_code=400)
    resp = requests.post(TOKEN_URL, data={
        "grant_type": "authorization_code",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "code": code,
        "redirect_uri": REDIRECT_URI,
        "code_verifier": verifier,
    }, timeout=10)
    if not resp.ok:
        return Response("Token exchange failed", status_code=502)

    token_data = resp.json()
    session_id, session = _session_from_tokens(token_data)

    # fetch user profile from Keycloak (which includes mapped Yandex attributes)
    userinfo_resp = requests.get(
        USERINFO_URL,
        headers={"Authorization": f"Bearer {session.access_token}"},
        timeout=10,
    )
    if userinfo_resp.ok:
        claims = userinfo_resp.json()
        at_claims = _jwt_claims(session.access_token)
        idp = at_claims.get("identity_provider", "local")
        _save_profile(session.username, claims, idp)
    else:
        logger.warning("userinfo request failed: %s", userinfo_resp.status_code)

    redirect = RedirectResponse(FRONTEND_URL)
    _set_cookie(redirect, session_id)
    return redirect


@app.get("/auth/status")
def status(session_id: Optional[str] = Cookie(default=None)):
    if not session_id:
        return JSONResponse({"authenticated": False})
    data = _resolve_session(session_id)
    if data is None:
        resp = JSONResponse({"authenticated": False})
        resp.delete_cookie("session_id", path="/")
        return resp
    new_id = _rotate(session_id)
    resp = JSONResponse({"authenticated": True, "username": data.username})
    _set_cookie(resp, new_id)
    return resp


@app.get("/auth/logout")
def logout(session_id: Optional[str] = Cookie(default=None)):
    import urllib.parse
    id_token = ""
    if session_id:
        data = sessions.pop(session_id, None)
        if data:
            id_token = data.id_token

    params = {"post_logout_redirect_uri": FRONTEND_URL}
    if id_token:
        params["id_token_hint"] = id_token

    keycloak_logout = f"{LOGOUT_URL}?{urllib.parse.urlencode(params)}"
    resp = RedirectResponse(keycloak_logout)
    resp.delete_cookie("session_id", path="/")
    return resp


@app.get("/auth/reports")
def reports(
    session_id: Optional[str] = Cookie(default=None),
    username: Optional[str] = Query(default=None),
):
    if not session_id:
        return Response(status_code=401)
    data = _resolve_session(session_id)
    if data is None:
        resp = JSONResponse({"error": "Unauthorized"}, status_code=401)
        resp.delete_cookie("session_id", path="/")
        return resp

    requested_user = username or data.username
    if requested_user != data.username:
        return JSONResponse({"error": "Access denied"}, status_code=403)

    new_id = _rotate(session_id)

    # Cache hit: report already in S3, return CDN link without querying OLAP
    if _s3_exists(requested_user):
        logger.info("S3 cache HIT for %s - OLAP not queried", requested_user)
        cdn_url = f"{CDN_URL}/{_s3_key(requested_user)}"
        resp = JSONResponse({"cdn_url": cdn_url})
        resp.headers["X-Cache-Source"] = "S3"
        _set_cookie(resp, new_id)
        return resp

    # Cache miss: query OLAP, upload to S3, return CDN link
    logger.info("S3 cache MISS for %s - querying OLAP", requested_user)
    report = _get_report(requested_user)
    if report is None:
        resp = JSONResponse({"error": "Report not found. ETL may not have run yet."}, status_code=404)
        _set_cookie(resp, new_id)
        return resp

    try:
        _s3_upload(requested_user, report)
        logger.info("S3 upload done for %s", requested_user)
    except Exception as e:
        logger.error("S3 upload failed for %s: %s", requested_user, e)

    cdn_url = f"{CDN_URL}/{_s3_key(requested_user)}"
    resp = JSONResponse({"cdn_url": cdn_url})
    resp.headers["X-Cache-Source"] = "OLAP"
    _set_cookie(resp, new_id)
    return resp
