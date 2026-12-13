# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import pytest

import fabric_cicd
import fabric_cicd.constants as constants
from fabric_cicd import configure_fabric_cloud, configure_fabric_fqdn
from fabric_cicd._common._exceptions import InputError
from fabric_cicd._common._validate_env_vars import _get_fabric_fqdn_url


class TestGetFabricFqdnUrl:
    """Tests for the _get_fabric_fqdn_url helper function."""

    def test_produces_correct_fqdn_url(self):
        url = _get_fabric_fqdn_url("f953f3da-c5f0-4e36-a644-c85933e35e2f")
        assert url == "https://f953f3dac5f04e36a644c85933e35e2f.zf9.w.api.fabric.microsoft.com"

    def test_rejects_workspace_id_without_dashes(self):
        with pytest.raises(ValueError, match="valid GUID with dashes"):
            _get_fabric_fqdn_url("f953f3dac5f04e36a644c85933e35e2f")


class TestConfigureFabricFqdn:
    """Tests for configure_fabric_fqdn."""

    def test_globals_updated(self, monkeypatch):
        monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://api.fabric.microsoft.com")
        monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", "https://api.powerbi.com")

        configure_fabric_fqdn("f953f3da-c5f0-4e36-a644-c85933e35e2f")

        expected = "https://f953f3dac5f04e36a644c85933e35e2f.zf9.w.api.fabric.microsoft.com"
        assert expected == constants.FABRIC_API_ROOT_URL
        assert expected == constants.DEFAULT_API_ROOT_URL

    def test_overwrite_warning_on_second_call(self, monkeypatch, mocker):
        monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://api.fabric.microsoft.com")
        monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", "https://api.powerbi.com")

        mock_logger = mocker.Mock()
        monkeypatch.setattr(fabric_cicd, "logger", mock_logger)

        configure_fabric_fqdn("f953f3da-c5f0-4e36-a644-c85933e35e2f")
        mock_logger.warning.assert_not_called()

        configure_fabric_fqdn("f953f3da-c5f0-4e36-a644-c85933e35e2f")
        mock_logger.warning.assert_called_once()


class TestConfigureFabricCloud:
    """Tests for configure_fabric_cloud."""

    @pytest.fixture(autouse=True)
    def _restore_constants(self, monkeypatch):
        monkeypatch.setattr(constants, "FABRIC_CLOUD", "public")
        monkeypatch.setattr(constants, "FABRIC_API_ROOT_URL", "https://api.fabric.microsoft.com")
        monkeypatch.setattr(constants, "DEFAULT_API_ROOT_URL", "https://api.powerbi.com")

    @pytest.mark.parametrize(
        ("cloud", "expected_url"),
        [("GCCHigh", "https://highapi.fabric.microsoft.us"), ("bleu", "https://api.fabric.sovcloud-api.fr")],
    )
    def test_sets_cloud_and_urls(self, cloud, expected_url):
        configure_fabric_cloud(cloud)

        assert cloud.lower() == constants.FABRIC_CLOUD
        assert expected_url == constants.FABRIC_API_ROOT_URL
        assert expected_url == constants.DEFAULT_API_ROOT_URL

    def test_public_restores_public_defaults(self):
        configure_fabric_cloud("gcchigh")
        configure_fabric_cloud("public")

        assert constants.FABRIC_CLOUD == "public"
        assert constants.FABRIC_API_ROOT_URL == "https://api.fabric.microsoft.com"
        assert constants.DEFAULT_API_ROOT_URL == "https://api.powerbi.com"

    def test_invalid_cloud_raises_and_leaves_constants(self):
        with pytest.raises(InputError):
            configure_fabric_cloud("moon")

        assert constants.FABRIC_CLOUD == "public"

    def test_fqdn_rejected_in_sovereign_cloud(self):
        configure_fabric_cloud("gcchigh")

        with pytest.raises(InputError, match="only supported in the public cloud"):
            configure_fabric_fqdn("f953f3da-c5f0-4e36-a644-c85933e35e2f")

        assert constants.FABRIC_API_ROOT_URL == "https://highapi.fabric.microsoft.us"

    def test_exported_from_package(self):
        assert "configure_fabric_cloud" in fabric_cicd.__all__
