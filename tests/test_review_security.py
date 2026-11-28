"""Regression tests for credential forms and sensitive subscription actions."""

from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.config_entries import ConfigEntries, ConfigEntry
from homeassistant.const import (
    CONF_CLIENT_ID,
    CONF_CLIENT_SECRET,
    CONF_PASSWORD,
    CONF_USERNAME,
)
from homeassistant.core import Context, HomeAssistant
from homeassistant.exceptions import Unauthorized
from homeassistant.helpers import config_validation as cv
from pyflumeng import Subscription

from custom_components.flume_ng import config_flow, services
from custom_components.flume_ng.const import (
    AUTH_TYPE_PERSONAL,
    AUTH_TYPE_PORTAL,
    CONF_AUTH_TYPE,
    CONF_TOKEN,
    DOMAIN,
)


def _fields(schema):
    """Use the same serializer as the installed Home Assistant version."""
    if hasattr(cv, "probatio"):
        fields = cv.probatio.to_field_list(
            schema, custom_serializer=cv.custom_serializer
        )
    else:
        fields = cv.voluptuous_serialize.convert(
            schema, custom_serializer=cv.custom_serializer
        )
    return {field["name"]: field for field in fields}


def _assert_password(field):
    assert field["selector"]["text"]["type"] == "password"
    assert field["required"] is True
    assert "default" not in field
    assert "suggested_value" not in field


@pytest.mark.parametrize(
    ("schema", "secrets"),
    [
        (config_flow.PORTAL_SCHEMA, (CONF_PASSWORD,)),
        (config_flow.PERSONAL_SCHEMA, (CONF_PASSWORD, CONF_CLIENT_SECRET)),
    ],
)
def test_initial_credentials(schema, secrets):
    fields = _fields(schema)
    for key in secrets:
        _assert_password(fields[key])
    data = {CONF_USERNAME: "test@example.invalid", CONF_PASSWORD: "password"}
    if CONF_CLIENT_SECRET in secrets:
        data.update({CONF_CLIENT_ID: "client", CONF_CLIENT_SECRET: "secret"})
    assert schema(data) == data


@pytest.mark.asyncio
@pytest.mark.parametrize("auth_type", [AUTH_TYPE_PORTAL, AUTH_TYPE_PERSONAL, None])
async def test_reauth_credentials(tmp_path, auth_type):
    data = {CONF_USERNAME: "test@example.invalid", CONF_PASSWORD: "old-password"}
    if auth_type is not None:
        data[CONF_AUTH_TYPE] = auth_type
    if auth_type != AUTH_TYPE_PORTAL:
        data.update({CONF_CLIENT_ID: "client", CONF_CLIENT_SECRET: "old-secret"})
    data[CONF_TOKEN] = {"access_token": "old-token"}
    hass = HomeAssistant(str(tmp_path))
    hass.config_entries = ConfigEntries(hass, {})
    entry = ConfigEntry(
        data=data,
        discovery_keys=MappingProxyType({}),
        domain=DOMAIN,
        minor_version=1,
        options={},
        source="user",
        subentries_data=None,
        title="Flume",
        unique_id=data[CONF_USERNAME],
        version=2,
    )
    with patch.object(hass.config_entries, "async_setup", AsyncMock()):
        await hass.config_entries.async_add(entry)
    flow = config_flow.FlumeConfigFlow()
    flow.hass = hass
    flow.flow_id = "test-flow"
    flow.handler = DOMAIN
    flow.context = {"source": "reauth", "unique_id": data[CONF_USERNAME]}
    result = await flow.async_step_reauth(data)
    fields = _fields(result["data_schema"])
    _assert_password(fields[CONF_PASSWORD])
    submitted = {CONF_PASSWORD: "new-password"}
    if auth_type != AUTH_TYPE_PORTAL:
        _assert_password(fields[CONF_CLIENT_SECRET])
        assert fields[CONF_CLIENT_ID]["default"] == "client"
        submitted[CONF_CLIENT_SECRET] = "new-secret"
        submitted[CONF_CLIENT_ID] = "client"
    else:
        assert CONF_CLIENT_SECRET not in fields
    assert result["data_schema"](submitted) == submitted
    assert "old-secret" not in repr(fields)
    assert "old-password" not in repr(fields)

    expected = {**data, **submitted, CONF_AUTH_TYPE: auth_type or AUTH_TYPE_PERSONAL}
    expected.pop(CONF_TOKEN)
    with (
        patch.object(
            config_flow,
            "validate_input",
            AsyncMock(side_effect=config_flow.InvalidAuth),
        ) as validate,
        patch.object(hass.config_entries, "async_reload", AsyncMock()) as reload,
    ):
        result = await flow.async_step_reauth_confirm(submitted)
        validate.assert_awaited_once_with(hass, expected)
        assert result["errors"] == {"base": "invalid_auth"}
        assert entry.data == data
        reload.assert_not_awaited()

    token = {"access_token": "new-token"}

    async def validate_credentials(hass_arg, credentials):
        assert hass_arg is hass
        assert credentials == expected
        return config_flow.ValidationResult(entry.title, token)

    with (
        patch.object(
            config_flow,
            "validate_input",
            AsyncMock(side_effect=validate_credentials),
        ) as validate,
        patch.object(hass.config_entries, "async_reload", AsyncMock()) as reload,
    ):
        result = await flow.async_step_reauth_confirm(submitted)
        validate.assert_awaited_once()
        assert result["reason"] == "reauth_successful"
        assert entry.data == {**expected, CONF_TOKEN: token}
        reload.assert_awaited_once_with(entry.entry_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("auth_type", [AUTH_TYPE_PORTAL, AUTH_TYPE_PERSONAL])
async def test_setup_invalid_auth(tmp_path, auth_type):
    hass = HomeAssistant(str(tmp_path))
    hass.config_entries = ConfigEntries(hass, {})
    flow = config_flow.FlumeConfigFlow()
    flow.hass = hass
    flow.flow_id = "test-flow"
    flow.handler = DOMAIN
    flow.context = {"source": "user"}
    submitted = {CONF_USERNAME: "test@example.invalid", CONF_PASSWORD: "password"}
    if auth_type == AUTH_TYPE_PERSONAL:
        submitted.update({CONF_CLIENT_ID: "client", CONF_CLIENT_SECRET: "secret"})
    step = (
        flow.async_step_personal
        if auth_type == AUTH_TYPE_PERSONAL
        else flow.async_step_portal
    )
    with patch.object(
        config_flow, "validate_input", AsyncMock(side_effect=config_flow.InvalidAuth)
    ):
        result = await step(submitted)
    assert result["errors"] == {"base": "invalid_auth"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action",
    [services.SERVICE_LIST_EMERGENCY_CONTACTS, services.SERVICE_LIST_SUBSCRIPTIONS],
)
async def test_subscription_actions_require_admin(tmp_path, action):
    hass = HomeAssistant(str(tmp_path))
    hass.auth = SimpleNamespace(
        async_get_user=AsyncMock(return_value=SimpleNamespace(is_admin=False))
    )
    services.async_setup_services(hass)
    call = {services.CONF_CONFIG_ENTRY: "test-entry"}
    entry = SimpleNamespace(
        runtime_data=SimpleNamespace(
            auth=SimpleNamespace(capabilities={"portal_api"}),
            client=SimpleNamespace(rate_limit=SimpleNamespace(to_dict=dict)),
        )
    )
    contact = Subscription(
        {"id": "1", "emergency_contact": True, "contact_name": "Example contact"}
    )
    with (
        patch.object(services, "_entry_from_call", return_value=entry) as lookup,
        patch.object(
            services, "_async_list_subscriptions", AsyncMock(return_value=[contact])
        ) as fetch,
    ):
        with pytest.raises(Unauthorized):
            await hass.services.async_call(
                DOMAIN,
                action,
                call,
                blocking=True,
                return_response=True,
                context=Context(user_id="non-admin"),
            )
        lookup.assert_not_called()
        fetch.assert_not_awaited()
        hass.auth.async_get_user.return_value.is_admin = True
        response = await hass.services.async_call(
            DOMAIN,
            action,
            call,
            blocking=True,
            return_response=True,
            context=Context(user_id="admin"),
        )
        key = (
            "contacts"
            if action == services.SERVICE_LIST_EMERGENCY_CONTACTS
            else "subscriptions"
        )
        assert response[key][0]["contact_name"] == "Example contact"
        fetch.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("auth_type", [AUTH_TYPE_PORTAL, AUTH_TYPE_PERSONAL])
@pytest.mark.parametrize("status", [401, 403, 503])
async def test_validate_input_auth_failure(tmp_path, requests_mock, auth_type, status):
    """Exercise the SDK auth response and the HA config-flow exception boundary."""
    from pyflumeng import constants

    hass = HomeAssistant(str(tmp_path))
    data = {
        CONF_AUTH_TYPE: auth_type,
        CONF_USERNAME: "test@example.invalid",
        CONF_PASSWORD: "password",
    }
    if auth_type == AUTH_TYPE_PORTAL:
        requests_mock.get(constants.PORTAL_API_URL + "/account/login", text="<form />")
        requests_mock.post(
            constants.PORTAL_OAUTH_AUTHORIZE_URL, status_code=status, text="<html />"
        )
    else:
        data.update({CONF_CLIENT_ID: "client", CONF_CLIENT_SECRET: "secret"})
        requests_mock.post(constants.URL_OAUTH_TOKEN, status_code=status, json={})
    expected = (
        config_flow.InvalidAuth if status in (401, 403) else config_flow.CannotConnect
    )
    with pytest.raises(expected):
        await config_flow.validate_input(hass, data)


@pytest.mark.parametrize("status", [401, 403, 503])
def test_setup_entry_auth_failure(requests_mock, status):
    """Existing entries must trigger reauth only when credentials are rejected."""
    from homeassistant.exceptions import ConfigEntryAuthFailed, ConfigEntryNotReady
    from pyflumeng import constants

    from custom_components.flume_ng import _setup_entry

    data = {
        CONF_AUTH_TYPE: AUTH_TYPE_PERSONAL,
        CONF_USERNAME: "test@example.invalid",
        CONF_PASSWORD: "password",
        CONF_CLIENT_ID: "client",
        CONF_CLIENT_SECRET: "secret",
    }
    requests_mock.post(constants.URL_OAUTH_TOKEN, status_code=status, json={})
    expected = ConfigEntryAuthFailed if status in (401, 403) else ConfigEntryNotReady
    with pytest.raises(expected):
        _setup_entry(SimpleNamespace(data=data))
