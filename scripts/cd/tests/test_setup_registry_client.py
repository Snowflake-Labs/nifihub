"""setup_registry_client: config is the source of truth for client properties."""

import types

import setup_registry_client


def test_update_clears_only_properties_set_live_but_not_in_config(monkeypatch):
    live = types.SimpleNamespace(
        component=types.SimpleNamespace(
            type="org.apache.nifi.github.GitHubFlowRegistryClient",
            properties={"Repository Owner": "o", "Default Branch": "dev", "App ID": None},
        )
    )
    sent = {}
    monkeypatch.setattr(setup_registry_client, "find_registry_client", lambda name: live)
    monkeypatch.setattr(
        setup_registry_client.nipyapi.versioning,
        "update_registry_client",
        lambda client, properties: sent.update(properties) or client,
    )

    setup_registry_client.setup(
        "nifihub", {"Repository Owner": "o"}, type_override="org.apache.nifi.github.GitHubFlowRegistryClient"
    )

    assert sent == {"Default Branch": None, "Repository Owner": "o"}
