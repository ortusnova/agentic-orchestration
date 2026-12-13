"""Sign-in routes and the identity and role checks every other route uses."""

from __future__ import annotations

import secrets
from typing import Callable

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from .auth import (
    APPROVER, COOKIE_NAME, DEFAULT_PROXY_USER_HEADER, LOGIN_COOKIE_NAME, LOGIN_MAX_AGE, PLANNER, REVIEW_JOB_HEADER,
    REVIEW_KEY_HEADER, Identity, Sessions, local_identity, proxy_identity, review_identity, roles_from_groups,
    safe_next, token_identity, verify_password,
)
from .config import Config
from .oidc import OIDCClient, OIDCError, pkce_pair


class LoginBody(BaseModel):
    password: str


def _identity_from_oidc_claims(claims: dict, config: Config) -> Identity | None:
    raw_groups = claims.get(config.oidc_roles_claim)
    roles = roles_from_groups(raw_groups, config.oidc_planner_group, config.oidc_approver_group)
    if not roles:
        return None
    if isinstance(raw_groups, str):
        norm_groups: tuple[str, ...] = tuple(
            dict.fromkeys(g.strip() for g in raw_groups.replace("|", ",").split(",") if g.strip())
        )
    elif isinstance(raw_groups, (list, tuple)):
        norm_groups = tuple(dict.fromkeys(str(g).strip() for g in raw_groups if str(g).strip()))
    else:
        norm_groups = ()
    return Identity(
        iss=str(claims["iss"]).rstrip("/"),
        sub=str(claims["sub"]),
        name=str(claims.get("name") or claims.get("preferred_username") or claims.get("email") or claims["sub"]),
        email=str(claims.get("email", "")),
        roles=roles,
        mode="oidc",
        username=str(claims.get("preferred_username") or claims["sub"]),
        groups=norm_groups,
    )


def make_checks(
    sessions: Sessions,
    review_key: str = "",
    config: Config | None = None,
    oidc: OIDCClient | None = None,
) -> tuple[Callable, Callable[[str], Callable]]:
    """``current_identity``, a dependency that returns the signed-in person or
    answers 401, and ``require_role(role)``, one that also answers 403. With
    ``review_key``, a preview's, a request that carries it in
    ``REVIEW_KEY_HEADER`` is its review's (``review_identity``).

    When ``config.proxy_auth`` is enabled, requests authenticate from trusted
    reverse-proxy headers (e.g. Authentik forward-auth). When ``oidc`` is
    configured, ``Authorization: Bearer <jwt>`` tokens issued by Authentik OIDC
    are also accepted for human CLI/editor/WebSocket clients.
    """

    async def authenticate_parts(headers, cookies) -> Identity:
        auth_header = headers.get("authorization")
        if config is not None and config.operator_token:
            tok_id = token_identity(config.operator_token, auth_header)
            if tok_id is not None:
                return tok_id
        if oidc is not None and config is not None and auth_header:
            scheme, _, bearer_tok = auth_header.partition(" ")
            if scheme.lower() == "bearer" and bearer_tok.strip():
                try:
                    claims = await oidc.validate_bearer_token(bearer_tok.strip())
                except OIDCError as exc:
                    raise HTTPException(status_code=401, detail=f"invalid bearer token: {exc}") from None
                oidc_id = _identity_from_oidc_claims(claims, config)
                if oidc_id is None:
                    raise HTTPException(
                        status_code=403,
                        detail={"code": "role_required", "message": "authenticated OIDC user holds no workbench role"},
                    )
                return oidc_id
        if config is not None and config.proxy_auth:
            user_header = config.proxy_auth_user_header or DEFAULT_PROXY_USER_HEADER
            identity = proxy_identity(
                user=headers.get(user_header),
                groups=headers.get(config.proxy_auth_groups_header) if config.proxy_auth_groups_header else None,
                email=headers.get(config.proxy_auth_email_header) if config.proxy_auth_email_header else None,
                name=headers.get(config.proxy_auth_name_header) if config.proxy_auth_name_header else None,
                uid=headers.get(config.proxy_auth_uid_header) if config.proxy_auth_uid_header else None,
                approver_group=config.proxy_auth_approver_group,
                planner_group=config.proxy_auth_planner_group,
            )
            if identity is None and review_key:
                identity = review_identity(review_key, headers.get(REVIEW_KEY_HEADER), headers.get(REVIEW_JOB_HEADER))
            if identity is None:
                raise HTTPException(status_code=401, detail="missing proxy authentication header")
            return identity

        identity = sessions.identity(cookies.get(COOKIE_NAME))
        if identity is None and review_key:
            identity = review_identity(review_key, headers.get(REVIEW_KEY_HEADER), headers.get(REVIEW_JOB_HEADER))
        if identity is None:
            raise HTTPException(status_code=401, detail="sign in first")
        return identity

    async def current_identity(request: Request) -> Identity:
        return await authenticate_parts(request.headers, request.cookies)

    current_identity.authenticate_parts = authenticate_parts

    def require_role(role: str) -> Callable:
        def check(identity: Identity = Depends(current_identity)) -> Identity:
            if not identity.has(role):
                raise HTTPException(status_code=403, detail={"code": "role_required", "message": f"this needs the {role} role"})
            return identity

        check.required_role = role  # read by the route-check test
        return check

    return current_identity, require_role


def auth_router(config: Config, sessions: Sessions, oidc: OIDCClient | None, current_identity: Callable) -> APIRouter:
    router = APIRouter(prefix="/api")

    def set_session(response: Response, identity: Identity) -> None:
        response.set_cookie(
            COOKIE_NAME, sessions.issue(identity), max_age=config.session_max_age,
            httponly=True, samesite="strict", secure=config.cookie_secure, path="/",
        )

    @router.get("/auth/mode")
    def mode() -> dict:
        """Public: how a person signs in here."""
        if config.proxy_auth:
            return {"mode": "proxy"}
        return {"mode": "oidc" if oidc else "local"}

    @router.get("/about")
    def about() -> dict:
        """Public: the license, and where to get the source, which the AGPL
        requires offering to everyone who uses the workbench."""
        return {"name": "plan-workbench", "license": "AGPL-3.0-or-later", "source_url": config.source_url}

    @router.post("/login")
    def login(body: LoginBody, response: Response) -> dict:
        if config.proxy_auth:
            raise HTTPException(status_code=404, detail="local password login is disabled in proxy auth mode")
        if oidc is not None:
            raise HTTPException(status_code=404, detail="sign in through the identity provider")
        if not verify_password(body.password, config.password_hash):
            raise HTTPException(status_code=401, detail="wrong password")
        set_session(response, local_identity())
        return {"signed_in": True}

    @router.get("/auth/login")
    async def oidc_login(next: str = "/") -> Response:
        if oidc is None:
            raise HTTPException(status_code=404, detail="the workbench runs in local mode")
        state, nonce = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
        verifier, challenge = pkce_pair()
        try:
            url = await oidc.authorize_url(state, nonce, challenge)
        except Exception as exc:  # the provider is unreachable or misconfigured
            raise HTTPException(status_code=502, detail={"code": "provider_unavailable", "message": f"the identity provider is unavailable: {exc}"}) from exc
        r = RedirectResponse(url, status_code=302)
        # Lax: the provider's redirect back is a cross-site top-level GET,
        # which a Strict cookie would not travel with.
        r.set_cookie(LOGIN_COOKIE_NAME, sessions.issue_login({"state": state, "nonce": nonce, "verifier": verifier, "next": safe_next(next)}),
                     max_age=LOGIN_MAX_AGE, httponly=True, samesite="lax", secure=config.cookie_secure, path="/api/auth")
        return r

    @router.get("/auth/callback")
    async def callback(request: Request, code: str = "", state: str = "", error: str = "") -> Response:
        if oidc is None:
            raise HTTPException(status_code=404, detail="the workbench runs in local mode")
        attempt = sessions.login(request.cookies.get(LOGIN_COOKIE_NAME))

        def refuse(reason: str) -> Response:
            # A refused sign-in also ends any earlier session in this
            # browser, so the refusal never leaves someone else signed in.
            r = RedirectResponse("/#/signin?error=" + reason, status_code=302)
            r.delete_cookie(LOGIN_COOKIE_NAME, path="/api/auth")
            r.delete_cookie(COOKIE_NAME, path="/")
            return r

        if error:
            return refuse("provider_refused")
        if attempt is None:
            return refuse("expired")
        if not state or not secrets.compare_digest(state, attempt.get("state", "")):
            return refuse("unverified")
        try:
            claims = await oidc.exchange(code, attempt["verifier"], attempt["nonce"])
        except OIDCError:
            return refuse("unverified")
        raw_groups = claims.get(config.oidc_roles_claim)
        roles = roles_from_groups(raw_groups, config.oidc_planner_group, config.oidc_approver_group)
        if not roles:
            return refuse("no_role")
        if isinstance(raw_groups, str):
            norm_groups: tuple[str, ...] = tuple(dict.fromkeys(g.strip() for g in raw_groups.replace("|", ",").split(",") if g.strip()))
        elif isinstance(raw_groups, (list, tuple)):
            norm_groups = tuple(dict.fromkeys(str(g).strip() for g in raw_groups if str(g).strip()))
        else:
            norm_groups = ()
        identity = Identity(
            iss=str(claims["iss"]).rstrip("/"),
            sub=str(claims["sub"]),
            name=str(claims.get("name") or claims.get("preferred_username") or claims.get("email") or claims["sub"]),
            email=str(claims.get("email", "")),
            roles=roles,
            mode="oidc",
            username=str(claims.get("preferred_username") or claims["sub"]),
            groups=norm_groups,
        )
        r = RedirectResponse(safe_next(attempt.get("next")), status_code=302)
        set_session(r, identity)
        r.delete_cookie(LOGIN_COOKIE_NAME, path="/api/auth")
        return r

    @router.post("/logout")
    async def logout(response: Response) -> dict:
        response.delete_cookie(COOKIE_NAME, path="/")
        end = None
        if oidc is not None:
            try:
                end = await oidc.end_session_url()
            except Exception:  # signing out locally never depends on the provider
                end = None
        return {"signed_in": False, "end_session_url": end}

    @router.get("/me")
    def me(identity: Identity = Depends(current_identity)) -> dict:
        return {"signed_in": True, "mode": identity.mode, "identity": identity.public()}

    return router


__all__ = ["APPROVER", "PLANNER", "auth_router", "make_checks"]
