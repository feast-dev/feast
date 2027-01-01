import copy
import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, Tuple, Type

# from feast.repo_config import FeastConfigBaseModel

logger = logging.getLogger(__name__)


class OnlineStoreCreator(ABC):
    # Set to True if one running store can serve many tests. Tests use a unique
    # project name and tear their own tables down, so this is safe for stores that
    # namespace data by project. Others must also clear leftovers in ``reset``.
    reusable: bool = False

    def __init__(self, project_name: str, **kwargs):
        self.project_name = project_name

    def create_online_store(self) -> dict[str, Any]:
        raise NotImplementedError

    def reset(self) -> None:
        """Clear state left by an earlier test, before a reused store's next test."""

    @abstractmethod
    def teardown(self):
        raise NotImplementedError


# One running store per creator class. Each pytest-xdist worker is its own process,
# so workers never share a store.
_running: Dict[Type[OnlineStoreCreator], Tuple[OnlineStoreCreator, Dict[str, Any]]] = {}


class SharedOnlineStoreCreator(OnlineStoreCreator):
    """Start a reusable store on first use and keep it until the session ends."""

    def __init__(
        self, creator_cls: Type[OnlineStoreCreator], project_name: str, **kwargs
    ):
        super().__init__(project_name)
        self._creator_cls = creator_cls

    def create_online_store(self) -> dict[str, Any]:
        if self._creator_cls in _running:
            creator, config = _running[self._creator_cls]
            creator.reset()
        else:
            creator = self._creator_cls(self.project_name)
            try:
                config = creator.create_online_store()
            except BaseException:
                _stop(creator)
                raise
            _running[self._creator_cls] = (creator, config)
        return copy.deepcopy(config)

    def teardown(self):
        """Leave the store running; ``stop_shared_online_stores`` stops it."""


def _stop(creator: OnlineStoreCreator) -> None:
    try:
        creator.teardown()
    except Exception:
        logger.warning("Failed to stop %s", type(creator).__name__, exc_info=True)


def stop_shared_online_stores() -> None:
    while _running:
        _, (creator, _config) = _running.popitem()
        _stop(creator)
