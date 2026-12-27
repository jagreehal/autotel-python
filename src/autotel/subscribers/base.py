"""Base classes for event subscribers."""

from abc import ABC, abstractmethod
from typing import Any


class EventSubscriber(ABC):
    """
    Base class for event subscribers.

    Event subscribers receive product events and forward them to external platforms
    like PostHog, Mixpanel, Amplitude, webhooks, or custom destinations.

    To write your own, implement ``send``. autotel calls it in the background, on its
    own event loop, so give the subscriber its own async client and wrap a blocking one
    in ``asyncio.to_thread``. Raise when delivery fails: autotel logs the error and
    pauses the subscriber after repeated failures.

    Add ``send_sync(event, properties)`` to deliver on the caller's thread in sync code.

    Example:
        >>> class MongoSubscriber(EventSubscriber):
        ...     def __init__(self, collection):
        ...         self.collection = collection
        ...
        ...     async def send(self, event, properties):
        ...         document = {"event": event, **properties}
        ...         await asyncio.to_thread(self.collection.insert_one, document)
    """

    @abstractmethod
    async def send(self, event: str, properties: dict[str, Any]) -> None:
        """
        Send event to destination.

        Args:
            event: Event name
            properties: Event properties
        """
        pass

    async def shutdown(self) -> None:  # noqa: B027
        """Shutdown subscriber (override if needed)."""
        pass
