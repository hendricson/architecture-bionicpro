import os
import secrets
import hashlib
import base64
import json
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import Dict, Optional

import requests
from cryptography.fernet import Fernet
from fastapi import FastAPI, Cookie, Response
from fastapi.responses import RedirectResponse, JSONResponse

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

TOKEN_URL = f"{KEYCLOAK_INTERNAL_URL}/realms/{REALM}/protocol/openid-connect/token"
AUTH_URL = f"{KEYCLOAK_BROWSER_URL}/realms/{REALM}/protocol/openid-connect/auth"
LOGOUT_URL = f"{KEYCLOAK_BROWSER_URL}/realms/{REALM}/protocol/openid-connect/logout"

# fernet key lives in process memory only
_fernet = Fernet(Fernet.generate_key())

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
    session_id, _ = _session_from_tokens(resp.json())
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
def reports(session_id: Optional[str] = Cookie(default=None)):
    if not session_id:
        return Response(status_code=401)
    data = _resolve_session(session_id)
    if data is None:
        return Response(status_code=401)
    new_id = _rotate(session_id)
    resp = JSONResponse({"message": "Reports data", "user": data.username})
    _set_cookie(resp, new_id)
    return resp
