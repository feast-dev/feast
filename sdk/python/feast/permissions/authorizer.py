"""Decides requests with an external engine instead of Feast permissions."""

import json
import logging
import threading
import time
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from feast.errors import AuthorizationUnavailableError
from feast.feast_object import ALL_RESOURCE_TYPES, FeastObject
from feast.permissions.action import AuthzedAction
from feast.permissions.user import User

if TYPE_CHECKING:
    from feast.permissions.auth_model import OpaAuthorizationConfig

logger = logging.getLogger(__name__)

_MAX_CACHED_DECISIONS = 10_000


class Authorizer(ABC):
    """An engine that replaces the permissions defined in the Feast registry."""

    @abstractmethod
    def permitted(
        self,
        user: User,
        project: str,
        resources: List[FeastObject],
        actions: List[AuthzedAction],
    ) -> List[bool]:
        """Tell for each resource whether *user* may execute all of *actions* on it.

        Implementations may block on the network.

        Raises:
            AuthorizationUnavailableError: If no decision could be made. Callers must
                treat this as a denial.
        """


def describe_resource(resource: FeastObject) -> Dict[str, Any]:
    """Describe a Feast object the way policies see it.

    The type is the most specific type that Feast permissions can name, so that a
    ``FileSource`` is a "DataSource" but a ``StreamFeatureView`` is not a "FeatureView".
    """
    resource_type = next(
        (cls for cls in type(resource).__mro__ if cls in ALL_RESOURCE_TYPES),
        type(resource),
    )
    return {
        "type": resource_type.__name__,
        "name": resource.name,
        "tags": dict(getattr(resource, "tags", None) or {}),
        "owner": getattr(resource, "owner", None) or "",
    }


class OpaAuthorizer(Authorizer):
    """Asks an Open Policy Agent server, using its Data API.

    One query covers all resources of a request. The policy must return the indexes of
    the allowed ones; anything else is an error, and errors deny access.
    """

    def __init__(self, config: "OpaAuthorizationConfig"):
        self._config = config
        self._session = requests.Session()
        # Queries have no side effects. One retry covers a connection that OPA closed
        # while it was idle.
        adapter = HTTPAdapter(
            pool_maxsize=50,
            max_retries=Retry(
                total=1,
                allowed_methods=None,
                status_forcelist=[],
                # Waiting as long as the answer says would exceed timeout_seconds.
                respect_retry_after_header=False,
            ),
        )
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)
        self._verify: Union[bool, str] = config.ca_cert_path or config.verify_ssl
        self._headers = (
            {"Authorization": f"Bearer {config.token}"} if config.token else {}
        )
        self._cache: Dict[str, tuple[float, bool]] = {}
        self._cache_lock = threading.Lock()

    def permitted(
        self,
        user: User,
        project: str,
        resources: List[FeastObject],
        actions: List[AuthzedAction],
    ) -> List[bool]:
        if not resources:
            return []
        common = {
            "user": {
                "name": user.username,
                "roles": list(user.roles or []),
                "groups": list(user.groups or []),
                "namespaces": list(user.namespaces or []),
                "claims": {
                    name: user.claims[name]
                    for name in self._config.forward_claims
                    if name in user.claims
                },
            },
            "project": project,
            "actions": [action.value for action in actions],
        }
        described = [describe_resource(resource) for resource in resources]
        if not self._config.cache_ttl_seconds:
            return self._query(common, described)

        keys = [
            json.dumps([common, resource], sort_keys=True, default=str)
            for resource in described
        ]
        decisions = self._cached(keys)
        missing = [i for i, decision in enumerate(decisions) if decision is None]
        if missing:
            fresh = self._query(common, [described[i] for i in missing])
            self._remember({keys[i]: allowed for i, allowed in zip(missing, fresh)})
            for i, allowed in zip(missing, fresh):
                decisions[i] = allowed
        return [bool(decision) for decision in decisions]

    def _query(
        self, common: Dict[str, Any], resources: List[Dict[str, Any]]
    ) -> List[bool]:
        body = json.dumps({"input": {**common, "resources": resources}}, default=str)
        try:
            response = self._session.post(
                self._config.url,
                data=body,
                headers={"Content-Type": "application/json", **self._headers},
                timeout=self._config.timeout_seconds,
                verify=self._verify,
                allow_redirects=False,
            )
        except requests.RequestException as e:
            raise self._unavailable(f"request failed: {e}") from e
        if response.status_code != 200:
            raise self._unavailable(f"it answered with status {response.status_code}")
        try:
            document = response.json()
        except ValueError as e:
            raise self._unavailable("its answer is not JSON") from e

        if not isinstance(document, dict) or "result" not in document:
            # OPA answers {} when the rule does not exist.
            raise self._unavailable(
                "the queried rule is undefined; check that the policy is loaded and "
                "that the url names it"
            )
        allowed = document["result"]
        if not isinstance(allowed, list) or not all(
            type(index) is int and 0 <= index < len(resources) for index in allowed
        ):
            raise self._unavailable(
                "the queried rule must return the indexes of the allowed resources"
            )
        return [index in set(allowed) for index in range(len(resources))]

    @staticmethod
    def _unavailable(reason: str) -> AuthorizationUnavailableError:
        logger.error("No authorization decision from OPA: %s", reason)
        # The reason can hold internal addresses, so users only get the summary.
        return AuthorizationUnavailableError()

    def _cached(self, keys: List[str]) -> List[Optional[bool]]:
        now = time.monotonic()
        with self._cache_lock:
            entries = [self._cache.get(key) for key in keys]
        return [entry[1] if entry and entry[0] > now else None for entry in entries]

    def _remember(self, decisions: Dict[str, bool]) -> None:
        now = time.monotonic()
        expires = now + self._config.cache_ttl_seconds
        with self._cache_lock:
            if len(self._cache) + len(decisions) > _MAX_CACHED_DECISIONS:
                self._cache = {k: v for k, v in self._cache.items() if v[0] > now}
                if len(self._cache) + len(decisions) > _MAX_CACHED_DECISIONS:
                    self._cache.clear()
            for key, allowed in decisions.items():
                self._cache[key] = (expires, allowed)
