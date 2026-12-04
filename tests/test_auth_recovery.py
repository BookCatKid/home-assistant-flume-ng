"""Coordinator failures must distinguish invalid credentials from API outages."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import UpdateFailed
from pyflumeng import FlumeAuthError, Notification

from custom_components.flume_ng import coordinator as flume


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
async def test_notification_enrichment_failure_requires_reauthentication():
    failure = FlumeAuthError("Invalid grant")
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


def test_notification_detail_does_not_hide_authentication_failure():
    failure = FlumeAuthError("Invalid grant")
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

    with pytest.raises(FlumeAuthError) as raised:
        coordinator._notification_payload(notification)

    assert raised.value is failure
