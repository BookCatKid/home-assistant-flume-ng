"""Coordinator failures must distinguish invalid credentials from API outages."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import UpdateFailed
from pyflumeng import (
    FlumeAuthError,
    FlumeHTTPError,
    Notification,
    NotificationPreference,
)
from requests import Response

from custom_components.flume_ng import coordinator as flume


def _http_error(status):
    response = Response()
    response.status_code = status
    return FlumeHTTPError("Flume API request failed", response)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "coordinator_type",
    [
        flume.FlumeDeviceDataUpdateCoordinator,
        flume.FlumeDeviceConnectionUpdateCoordinator,
        flume.FlumeNotificationDataUpdateCoordinator,
        flume.FlumeCurrentFlowDataUpdateCoordinator,
        flume.FlumePortalDeviceDataUpdateCoordinator,
        flume.FlumeUsageBreakdownDataUpdateCoordinator,
    ],
)
@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (FlumeAuthError("Invalid grant"), ConfigEntryAuthFailed),
        (_http_error(401), ConfigEntryAuthFailed),
        (_http_error(403), ConfigEntryAuthFailed),
        (_http_error(500), UpdateFailed),
        (OSError("Connection failed"), UpdateFailed),
    ],
)
async def test_coordinator_authentication_failures(coordinator_type, failure, expected):
    coordinator = object.__new__(coordinator_type)
    coordinator.hass = SimpleNamespace(
        async_add_executor_job=AsyncMock(side_effect=failure)
    )
    coordinator.flume_device = SimpleNamespace(update_force=lambda: None)
    coordinator.client = SimpleNamespace(get_current_flow=lambda _: None)
    coordinator.device_id = "meter"

    with pytest.raises(expected) as raised:
        await coordinator._async_update_data()

    assert raised.value.__cause__ is failure


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [FlumeAuthError("Invalid grant"), _http_error(401)])
async def test_notification_enrichment_failure_requires_reauthentication(failure):
    coordinator = object.__new__(flume.FlumeNotificationDataUpdateCoordinator)
    coordinator.hass = SimpleNamespace(
        async_add_executor_job=AsyncMock(
            side_effect=[[Notification({"id": "new"})], failure]
        )
    )
    coordinator._seen_notification_ids = set()

    with pytest.raises(ConfigEntryAuthFailed) as raised:
        await coordinator._async_update_data()

    assert raised.value.__cause__ is failure
    assert coordinator._seen_notification_ids == set()


@pytest.mark.parametrize("failure", [FlumeAuthError("Invalid grant"), _http_error(401)])
def test_notification_detail_does_not_hide_authentication_failure(failure):
    coordinator = object.__new__(flume.FlumeNotificationDataUpdateCoordinator)
    coordinator.client = SimpleNamespace(
        get_notification_usage_detail=Mock(side_effect=failure)
    )
    notification = Notification(
        {
            "id": "new",
            "extra": {
                "query": {
                    "since_datetime": "2026-12-01 00:00:00",
                    "until_datetime": "2026-12-02 00:00:00",
                    "tz": "UTC",
                    "bucket": "DAY",
                }
            },
        }
    )

    with pytest.raises(type(failure)) as raised:
        coordinator._notification_payload(notification)

    assert raised.value is failure


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (FlumeAuthError("Invalid grant"), ConfigEntryAuthFailed),
        (_http_error(401), ConfigEntryAuthFailed),
        (_http_error(403), ConfigEntryAuthFailed),
        (_http_error(500), FlumeHTTPError),
    ],
)
async def test_notification_preference_authentication_failure(failure, expected):
    coordinator = object.__new__(flume.FlumePortalDeviceDataUpdateCoordinator)
    coordinator._subscription_lock = asyncio.Lock()
    coordinator.data = SimpleNamespace(
        subscriptions={"subscription": SimpleNamespace(id="subscription")}
    )
    coordinator.hass = SimpleNamespace(
        async_add_executor_job=AsyncMock(side_effect=failure)
    )
    coordinator.client = SimpleNamespace(
        set_subscription_notification_preference=Mock()
    )
    coordinator.async_refresh = AsyncMock()

    with pytest.raises(expected) as raised:
        await coordinator.async_set_notification_type(
            "subscription", NotificationPreference.BATTERY, True
        )

    assert isinstance(raised.value, expected)
    if expected is ConfigEntryAuthFailed:
        assert raised.value.__cause__ is failure
    else:
        assert raised.value is failure
    coordinator.async_refresh.assert_not_awaited()
