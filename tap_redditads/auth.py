"""Reddit OAuth2 refresh-token authenticator for tap-redditads.

Reddit issues Ads API access tokens from ``https://www.reddit.com/api/v1/access_token``
for a long-lived refresh token (``duration=permanent`` at consent). The client ID
and secret go in an HTTP Basic header, not the form body, and Reddit rejects token
requests without a descriptive ``User-Agent``. ``SingletonMeta`` shares one token
across every stream and account partition in a run.
"""

from __future__ import annotations

import base64
import sys
from typing import Any

from singer_sdk.authenticators import OAuthAuthenticator, SingletonMeta

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

REDDIT_TOKEN_ENDPOINT = "https://www.reddit.com/api/v1/access_token"  # noqa: S105


class RedditAdsAuthenticator(OAuthAuthenticator, metaclass=SingletonMeta):
    """Refresh-token grant with HTTP Basic client credentials."""

    def __init__(
        self,
        *,
        client_id: str,
        client_secret: str,
        refresh_token: str,
        user_agent: str,
        **kwargs: Any,
    ) -> None:
        """Build the Basic header; the rest goes to ``OAuthAuthenticator``.

        Args:
            client_id: Reddit app client ID.
            client_secret: Reddit app client secret.
            refresh_token: Permanent refresh token of the Reddit user with Ads access.
            user_agent: ``User-Agent`` sent to the token endpoint.
            **kwargs: ``auth_endpoint``, ``default_expiration``.
        """
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        super().__init__(
            client_id=client_id,
            client_secret=client_secret,
            oauth_headers={
                "Authorization": f"Basic {basic}",
                "User-Agent": user_agent,
            },
            **kwargs,
        )
        self._refresh_token = refresh_token

    @override
    @property
    def oauth_request_body(self) -> dict[str, Any]:
        """Form body posted to the token endpoint (credentials are in the header)."""
        return {"grant_type": "refresh_token", "refresh_token": self._refresh_token}

    @override
    def handle_error(self, *, content: str, status_code: int | None) -> None:
        """Log the status only: token error bodies stay out of stdout and Airflow logs.

        The SDK default logs up to 1000 characters of the body. Reddit's token errors
        carry only an ``error`` code, but the rule for every Level tap is that no
        response body reaches the logs.
        """
        self.logger.error(
            "Reddit token refresh failed with HTTP %s. Check client_id, client_secret "
            "and refresh_token (a revoked or expired refresh token returns 400/401).",
            status_code or "unknown",
        )
