import json
from datetime import datetime, timezone
from typing import Any
from unittest.mock import Mock, patch

import pytest
import requests
from pydantic import Secret

from unstructured_ingest.error import UserAuthError, ValueError
from unstructured_ingest.processes.connectors.onedrive import (
    MICROSOFT_ROLE_MAPPING,
    OnedriveAccessConfig,
    OnedriveConnectionConfig,
    OnedriveIndexer,
    OnedriveIndexerConfig,
)


class TestOnedriveAccessConfig:
    def test_client_cred_only(self):
        config = OnedriveAccessConfig(client_cred="secret-value")
        assert config.client_cred == "secret-value"
        assert config.oauth_token is None

    def test_client_cred_and_password(self):
        config = OnedriveAccessConfig(client_cred="secret-value", password="user-password")
        assert config.client_cred == "secret-value"
        assert config.password == "user-password"
        assert config.oauth_token is None

    def test_oauth_token_only(self):
        config = OnedriveAccessConfig(oauth_token="ey.access.token")
        assert config.oauth_token == "ey.access.token"
        assert config.client_cred is None

    def test_no_auth_raises_error(self):
        with pytest.raises(ValueError, match="must be set"):
            OnedriveAccessConfig()

    def test_oauth_and_client_cred_raises_error(self):
        with pytest.raises(ValueError, match="cannot use both"):
            OnedriveAccessConfig(
                client_cred="secret-value",
                oauth_token="ey.access.token",
            )

    def test_oauth_and_password_raises_error(self):
        with pytest.raises(ValueError, match="cannot use both"):
            OnedriveAccessConfig(
                password="user-password",
                oauth_token="ey.access.token",
            )

    def test_empty_oauth_token_treated_as_missing(self):
        # validator and runtime both use truthiness; pin that consistency
        with pytest.raises(ValueError, match="must be set"):
            OnedriveAccessConfig(oauth_token="")


class TestOnedriveConnectionConfig:
    def test_client_cred_without_client_id_raises(self):
        # client_cred auth needs client_id; reject at config time so users
        # don't hit cryptic AADSTS / MSAL errors at runtime
        with pytest.raises(ValueError, match="client_id is required"):
            OnedriveConnectionConfig(
                user_pname="alice@contoso.com",
                tenant="tenant-id",
                access_config=Secret(OnedriveAccessConfig(client_cred="secret-value")),
            )

    def test_oauth_token_without_client_id_succeeds(self):
        config = OnedriveConnectionConfig(
            user_pname="alice@contoso.com",
            tenant="tenant-id",
            access_config=Secret(OnedriveAccessConfig(oauth_token="ey.access.token")),
        )
        assert config.client_id is None


class TestExtractIdentityIdsFromRaw:
    def test_azure_ad_user_from_granted_to_v2(self):
        raw = {
            "grantedToV2": {
                "user": {"id": "user-uuid-1", "displayName": "Alice"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == {"user-uuid-1"}
        assert groups == set()

    def test_azure_ad_group_from_granted_to_v2(self):
        raw = {
            "grantedToV2": {
                "group": {"id": "group-uuid-1", "displayName": "Owners M365"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == set()
        assert groups == {"group-uuid-1"}

    def test_falls_back_to_granted_to_when_v2_missing(self):
        raw = {
            "grantedTo": {
                "user": {"id": "user-uuid-fallback"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == {"user-uuid-fallback"}

    def test_prefers_v2_over_granted_to(self):
        raw = {
            "grantedToV2": {"user": {"id": "v2-user"}},
            "grantedTo": {"user": {"id": "v1-user"}},
        }
        users, _ = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == {"v2-user"}

    def test_link_based_grants(self):
        raw = {
            "grantedToIdentitiesV2": [
                {"user": {"id": "link-user-1"}},
                {"group": {"id": "link-group-1"}},
            ],
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == {"link-user-1"}
        assert groups == {"link-group-1"}

    def test_skips_entries_without_id(self):
        raw = {
            "grantedToV2": {
                "user": {"displayName": "No ID User"},
                "group": {"displayName": "No ID Group"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == set()
        assert groups == set()

    def test_empty_props_returns_empty(self):
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw({})
        assert users == set()
        assert groups == set()

    def test_v2_sitegroup_does_not_fall_through_to_v1(self):
        # v2 supersedes v1 entirely; siteGroup-only v2 must not fall through
        raw = {
            "grantedToV2": {
                "siteGroup": {"id": "3", "displayName": "Owners"},
            },
            "grantedTo": {
                "user": {"id": "stale-v1-user"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == set()
        assert groups == set()

    def test_site_group_numeric_ids_ignored(self):
        raw = {
            "grantedToV2": {
                "siteGroup": {"id": "3", "displayName": "Owners"},
            },
        }
        users, groups = OnedriveIndexer._extract_identity_ids_from_raw(raw)
        assert users == set()
        assert groups == set()


class TestExtractPermissions:
    @pytest.fixture
    def indexer(self):
        indexer = Mock(spec=OnedriveIndexer)
        indexer.extract_permissions = OnedriveIndexer.extract_permissions.__get__(
            indexer, OnedriveIndexer
        )
        indexer._extract_identity_ids_from_raw = OnedriveIndexer._extract_identity_ids_from_raw
        return indexer

    def test_empty_permissions_returns_normalized_all_empty_triple(self, indexer):
        # A revoked/empty permission set normalizes to the same all-empty triple
        # as permissions whose roles map to no operation, so both hash equally.
        result = indexer.extract_permissions([])
        assert result == [
            {"read": {"users": [], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_owner_role_maps_to_all_operations(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["owner"],
                    "grantedToV2": {"user": {"id": "owner-uuid"}},
                }
            ]
        )
        assert result == [
            {"read": {"users": ["owner-uuid"], "groups": []}},
            {"update": {"users": ["owner-uuid"], "groups": []}},
            {"delete": {"users": ["owner-uuid"], "groups": []}},
        ]

    def test_read_role_maps_to_read_only(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["read"],
                    "grantedToV2": {"user": {"id": "reader-uuid"}},
                }
            ]
        )
        assert result == [
            {"read": {"users": ["reader-uuid"], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_write_role_maps_to_read_and_update(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["write"],
                    "grantedToV2": {"group": {"id": "writers-group"}},
                }
            ]
        )
        assert result == [
            {"read": {"users": [], "groups": ["writers-group"]}},
            {"update": {"users": [], "groups": ["writers-group"]}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_multiple_permissions_merged(self, indexer):
        perms = [
            {
                "roles": ["owner"],
                "grantedToV2": {"group": {"id": "owners-group"}},
            },
            {
                "roles": ["write"],
                "grantedToV2": {"user": {"id": "kevin-uuid"}},
            },
            {
                "roles": ["read"],
                "grantedToV2": {"user": {"id": "visitor-uuid"}},
            },
        ]
        result = indexer.extract_permissions(perms)
        assert result == [
            {"read": {"users": sorted(["kevin-uuid", "visitor-uuid"]), "groups": ["owners-group"]}},
            {"update": {"users": ["kevin-uuid"], "groups": ["owners-group"]}},
            {"delete": {"users": [], "groups": ["owners-group"]}},
        ]

    def test_site_group_only_permission_skipped(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["read"],
                    "grantedToV2": {
                        "siteGroup": {"id": "4", "displayName": "Visitors"},
                    },
                }
            ]
        )
        assert result == [
            {"read": {"users": [], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_unmapped_role_logged_and_skipped(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["some_future_role"],
                    "grantedToV2": {"user": {"id": "user-1"}},
                }
            ]
        )
        assert result == [
            {"read": {"users": [], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_limited_access_role_produces_no_operations(self, indexer):
        result = indexer.extract_permissions(
            [
                {
                    "roles": ["sp.limited access"],
                    "grantedToV2": {"user": {"id": "user-1"}},
                }
            ]
        )
        assert result == [
            {"read": {"users": [], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]

    def test_ids_are_sorted_for_deterministic_output(self, indexer):
        perms = [
            {"roles": ["read"], "grantedToV2": {"user": {"id": "zzz-user"}}},
            {"roles": ["read"], "grantedToV2": {"user": {"id": "aaa-user"}}},
        ]
        result = indexer.extract_permissions(perms)
        read_users = result[0]["read"]["users"]
        assert read_users == ["aaa-user", "zzz-user"]

    def test_output_matches_google_drive_schema(self, indexer):
        result = indexer.extract_permissions(
            [{"roles": ["read"], "grantedToV2": {"user": {"id": "u1"}}}]
        )
        assert len(result) == 3
        assert list(result[0].keys()) == ["read"]
        assert list(result[1].keys()) == ["update"]
        assert list(result[2].keys()) == ["delete"]
        for entry in result:
            val = list(entry.values())[0]
            assert set(val.keys()) == {"users", "groups"}
            assert isinstance(val["users"], list)
            assert isinstance(val["groups"], list)


def _make_drive_item(name: str = "test.docx") -> Mock:
    drive_item = Mock()
    drive_item.name = name
    drive_item.parent_reference.path = "/drives/d1/root:"
    # office365-rest-python-client exposes this as camelCase `driveId`
    drive_item.parent_reference.driveId = "d1"
    drive_item.last_modified_datetime = None
    drive_item.created_datetime = None
    drive_item.id = f"item-{name}"
    drive_item.etag = "etag-1"
    drive_item.properties = {}
    return drive_item


def _make_indexer() -> OnedriveIndexer:
    conn = Mock(spec=OnedriveConnectionConfig)
    conn.user_pname = "test@example.com"
    idx_config = Mock(spec=OnedriveIndexerConfig)
    idx_config.path = ""
    return OnedriveIndexer(connection_config=conn, index_config=idx_config)


class TestDriveItemToFileDataSync:
    def test_permissions_attached_when_passed(self):
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        raw_perms = [
            {
                "roles": ["read"],
                "grantedToV2": {"user": {"id": "user-1"}},
            }
        ]
        file_data = indexer.drive_item_to_file_data_sync(drive_item, raw_permissions=raw_perms)
        assert file_data.metadata.permissions_data is not None
        assert len(file_data.metadata.permissions_data) == 3

    def test_permissions_none_when_kwarg_omitted(self):
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        file_data = indexer.drive_item_to_file_data_sync(drive_item)
        assert file_data.metadata.permissions_data is None

    def test_permissions_captured_when_empty_list_passed(self):
        # An empty list is a genuine "all access revoked" state (distinct from a
        # failed fetch, which is None): it produces the normalized all-empty
        # triple plus a stable digest so revocation is detected. Pinning the
        # exact shape guards against representation drift that would look like an
        # ACL change.
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        file_data = indexer.drive_item_to_file_data_sync(drive_item, raw_permissions=[])
        assert file_data.metadata.permissions_data == [
            {"read": {"users": [], "groups": []}},
            {"update": {"users": [], "groups": []}},
            {"delete": {"users": [], "groups": []}},
        ]
        assert file_data.metadata.permissions_version is not None

    def test_permissions_none_when_fetch_unavailable(self):
        # None means the permission fetch was unavailable this run; leave the
        # ACL fields unset rather than fabricating a revocation.
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        file_data = indexer.drive_item_to_file_data_sync(drive_item, raw_permissions=None)
        assert file_data.metadata.permissions_data is None
        assert file_data.metadata.permissions_version is None

    @pytest.mark.parametrize(
        "stamp",
        [
            datetime(1601, 1, 1, 0, 0, 0),
            datetime(1601, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        ],
    )
    def test_windows_null_filetime_is_omitted(self, stamp: datetime):
        # Microsoft Graph uses 1601-01-01 00:00:00 (the Windows FILETIME epoch)
        # as a null timestamp. Indexing that file must not raise, and the null
        # must not be stored as a modification time.
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        drive_item.last_modified_datetime = stamp
        drive_item.created_datetime = stamp
        file_data = indexer.drive_item_to_file_data_sync(drive_item)
        assert file_data.metadata.date_modified is None
        assert file_data.metadata.date_created is None

    def test_unrepresentable_timestamp_is_omitted(self):
        # Platforms whose C mktime rejects a date raise from datetime.timestamp()
        # (OSError on Windows for the 1601 null filetime; ValueError here for
        # year 1). The file is still indexed, with that date left unset.
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        drive_item.last_modified_datetime = datetime(1, 1, 1, 0, 0, 0)
        drive_item.created_datetime = datetime(2024, 6, 1, 12, 0, 0)
        file_data = indexer.drive_item_to_file_data_sync(drive_item)
        assert file_data.metadata.date_modified is None
        assert float(file_data.metadata.date_created) == pytest.approx(
            datetime(2024, 6, 1, 12, 0, 0).timestamp()
        )

    def test_real_timestamp_is_preserved(self):
        indexer = _make_indexer()
        drive_item = _make_drive_item()
        modified = datetime(2024, 6, 1, 12, 0, 0)
        created = datetime(2024, 5, 1, 8, 30, 0)
        drive_item.last_modified_datetime = modified
        drive_item.created_datetime = created
        file_data = indexer.drive_item_to_file_data_sync(drive_item)
        assert float(file_data.metadata.date_modified) == pytest.approx(modified.timestamp())
        assert float(file_data.metadata.date_created) == pytest.approx(created.timestamp())


def _batch_response(status_code: int = 200, responses: list[dict[str, Any]] | None = None) -> Mock:
    resp = Mock()
    resp.status_code = status_code
    resp.json.return_value = {"responses": responses or []}
    resp.text = ""
    return resp


class TestFetchPermissionsRaw:
    def test_empty_drive_items_short_circuits(self):
        indexer = _make_indexer()
        with patch("requests.post") as mock_post:
            result = indexer._fetch_permissions_raw([], access_token="tok")
        assert result == {}
        mock_post.assert_not_called()

    def test_happy_path_returns_per_item_dicts(self):
        indexer = _make_indexer()
        items = [_make_drive_item(f"f{i}.docx") for i in range(3)]
        body = _batch_response(
            responses=[
                {
                    "id": "0",
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": "a"}}}]},
                },
                {
                    "id": "1",
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": "b"}}}]},
                },
                {
                    "id": "2",
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": "c"}}}]},
                },
            ]
        )
        with patch("requests.post", return_value=body) as mock_post:
            result = indexer._fetch_permissions_raw(items, access_token="tok")

        mock_post.assert_called_once()
        args, kwargs = mock_post.call_args
        assert args[0] == "https://graph.microsoft.com/v1.0/$batch"
        assert kwargs["headers"]["Authorization"] == "Bearer tok"
        assert kwargs["json"] == {
            "requests": [
                {"id": "0", "method": "GET", "url": "/drives/d1/items/item-f0.docx/permissions"},
                {"id": "1", "method": "GET", "url": "/drives/d1/items/item-f1.docx/permissions"},
                {"id": "2", "method": "GET", "url": "/drives/d1/items/item-f2.docx/permissions"},
            ]
        }
        # Each item maps to its own list, all distinct (no singleton bleed)
        assert {di_id: r[0]["grantedToV2"]["user"]["id"] for di_id, r in result.items()} == {
            "item-f0.docx": "a",
            "item-f1.docx": "b",
            "item-f2.docx": "c",
        }

    def test_per_item_403_yields_none_for_that_item(self):
        indexer = _make_indexer()
        items = [_make_drive_item(f"f{i}.docx") for i in range(2)]
        body = _batch_response(
            responses=[
                {
                    "id": "0",
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": "a"}}}]},
                },
                {"id": "1", "status": 403, "body": {"error": {"message": "forbidden"}}},
            ]
        )
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")

        assert result["item-f0.docx"][0]["grantedToV2"]["user"]["id"] == "a"
        # A forbidden sub-response is "unavailable", not "no permissions": None,
        # so it is never mistaken for a revocation.
        assert result["item-f1.docx"] is None

    def test_per_item_200_empty_value_is_empty_list(self):
        # A 200 with an empty value list is a genuine "no permissions" state
        # (all access revoked): represented as [] and kept distinct from None.
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(responses=[{"id": "0", "status": 200, "body": {"value": []}}])
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert result == {"item-f.docx": []}

    def test_per_item_null_body_degrades_to_none(self):
        # A 200 with a null body must not crash the index run; it degrades to
        # None (unavailable), not [] (which would be a fabricated revocation).
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(responses=[{"id": "0", "status": 200, "body": None}])
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert result == {"item-f.docx": None}

    def test_per_item_200_missing_value_key_degrades_to_none(self):
        # A 200 body with no "value" key is malformed/unavailable -> None, not a
        # fabricated revocation.
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(responses=[{"id": "0", "status": 200, "body": {}}])
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert result == {"item-f.docx": None}

    @pytest.mark.parametrize(
        "malformed_body",
        [
            [],  # non-dict body (list)
            "invalid",  # non-dict body (string)
            {"value": "invalid"},  # value present but not a list
            {"value": {}},  # value present but not a list
        ],
    )
    def test_per_item_malformed_200_body_degrades_to_none(self, malformed_body):
        # A 200 can still carry a malformed body. Any non-dict body or non-list
        # value must degrade to None (skip the digest), never crash the run or
        # fabricate a revocation.
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(responses=[{"id": "0", "status": 200, "body": malformed_body}])
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert result == {"item-f.docx": None}

    def test_envelope_401_raises_user_auth_error(self):
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(status_code=401)
        with (
            patch("requests.post", return_value=body),
            pytest.raises(UserAuthError, match="Unauthorized"),
        ):
            indexer._fetch_permissions_raw(items, access_token="bad-token")

    def test_envelope_500_degrades_gracefully(self):
        indexer = _make_indexer()
        items = [_make_drive_item(f"f{i}.docx") for i in range(2)]
        body = _batch_response(status_code=500)
        body.text = "internal server error"
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert result == {"item-f0.docx": None, "item-f1.docx": None}

    def test_429_triggers_retry_then_succeeds(self):
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        throttled = _batch_response(status_code=429)
        success = _batch_response(
            responses=[
                {
                    "id": "0",
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": "x"}}}]},
                }
            ]
        )
        with (
            patch("requests.post", side_effect=[throttled, success]) as mock_post,
            patch("tenacity.wait_exponential.__call__", return_value=0),
        ):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert mock_post.call_count == 2
        assert result["item-f.docx"][0]["grantedToV2"]["user"]["id"] == "x"

    def test_network_errors_exhaust_retries_then_degrade(self):
        indexer = _make_indexer()
        items = [_make_drive_item(f"f{i}.docx") for i in range(2)]
        with (
            patch(
                "requests.post",
                side_effect=requests.exceptions.ConnectionError("dns down"),
            ) as mock_post,
            patch("tenacity.wait_exponential.__call__", return_value=0),
        ):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        assert mock_post.call_count == 5  # stop_after_attempt(5)
        assert result == {"item-f0.docx": None, "item-f1.docx": None}

    def test_malformed_sub_response_id_skipped(self):
        indexer = _make_indexer()
        items = [_make_drive_item("f.docx")]
        body = _batch_response(
            responses=[
                {"id": "not-an-int", "status": 200, "body": {"value": []}},
                {"id": "99", "status": 200, "body": {"value": []}},  # out of range
            ]
        )
        with patch("requests.post", return_value=body):
            result = indexer._fetch_permissions_raw(items, access_token="tok")
        # malformed entries are skipped; the item never got a 200, so it stays
        # None (unavailable), not [] (which would imply a genuine revocation)
        assert result == {"item-f.docx": None}


class TestSingletonBleedRegression:
    """Pins the office365-rest-python-client IdentitySet mutable-default-arg
    bug and our raw-JSON workaround. Fails loudly if anyone reverts to typed
    accessors (perm.granted_to_v2.user.id, Permission.to_json(), etc.)."""

    def test_office365_sdk_typed_accessor_is_corrupted(self):
        # If this ever passes with distinct IDs, upstream has been fixed and
        # the raw-JSON workaround in onedrive.py can be removed.
        try:
            from office365.graph_client import GraphClient
            from office365.onedrive.driveitems.driveItem import DriveItem
            from office365.runtime.paths.resource_path import ResourcePath
        except ImportError:
            pytest.skip("office365-rest-python-client not installed")

        client = GraphClient(lambda: {"access_token": "x", "token_type": "Bearer"})
        di = DriveItem(client, ResourcePath("items/abc"))
        perms = di.permissions
        di.properties["permissions"] = perms
        perms.clear_state()
        for i, uid in enumerate(["alice", "bob", "carol"]):
            perms.set_property(
                i,
                {"id": f"p{i}", "roles": ["read"], "grantedToV2": {"user": {"id": uid}}},
            )

        # all three Permission objects share the Identity singleton, so every
        # typed read collapses to the last user written
        seen = {p.granted_to_v2.user.id for p in di.permissions}
        assert len(seen) == 1, (
            "Upstream office365 IdentitySet may have been fixed; "
            "consider removing the raw-JSON workaround in onedrive.py"
        )

    def test_raw_json_path_preserves_distinct_users(self):
        indexer = _make_indexer()
        items = [_make_drive_item(f"f{i}.docx") for i in range(3)]

        batch_payload = {
            "responses": [
                {
                    "id": str(i),
                    "status": 200,
                    "body": {"value": [{"roles": ["read"], "grantedToV2": {"user": {"id": uid}}}]},
                }
                for i, uid in enumerate(["alice", "bob", "carol"])
            ]
        }

        by_id = indexer._parse_batch_response(batch_payload, items)
        seen_ids = [by_id[di.id][0]["grantedToV2"]["user"]["id"] for di in items]
        assert seen_ids == ["alice", "bob", "carol"]

        # And running them through extract_permissions yields three distinct users
        merged_raw_perms = [p for di in items for p in by_id[di.id]]
        result = indexer.extract_permissions(merged_raw_perms)
        assert sorted(result[0]["read"]["users"]) == ["alice", "bob", "carol"]


class TestRoleMapping:
    def test_all_roles_map_to_valid_operations(self):
        valid_ops = {"read", "update", "delete"}
        for role, ops in MICROSOFT_ROLE_MAPPING.items():
            for op in ops:
                assert op in valid_ops, f"role {role!r} maps to invalid op {op!r}"

    def test_read_is_subset_of_write(self):
        read_ops = set(MICROSOFT_ROLE_MAPPING["read"])
        write_ops = set(MICROSOFT_ROLE_MAPPING["write"])
        assert read_ops.issubset(write_ops)

    def test_write_is_subset_of_owner(self):
        write_ops = set(MICROSOFT_ROLE_MAPPING["write"])
        owner_ops = set(MICROSOFT_ROLE_MAPPING["owner"])
        assert write_ops.issubset(owner_ops)


def _graph_page(items: list[dict], next_link: str | None = None) -> requests.Response:
    body: dict[str, Any] = {"value": items}
    if next_link:
        body["@odata.nextLink"] = next_link
    response = requests.Response()
    response.status_code = 200
    response.headers["Content-Type"] = "application/json"
    response._content = json.dumps(body).encode()
    return response


@pytest.mark.parametrize("recursive", [False, True])
def test_list_objects_follows_next_link(recursive):
    """Graph returns folder children in pages; every page must be indexed."""
    from office365.graph_client import GraphClient

    next_link = "https://graph.microsoft.com/v1.0/drives/d/items/f/children?$skiptoken=2"
    pages = [
        _graph_page([{"id": "1", "name": "a.txt", "file": {}}], next_link),
        _graph_page(
            [
                {"id": "2", "name": "b.txt", "file": {}},
                {"id": "subfolder", "name": "nested", "folder": {}},
            ]
        ),
    ]
    expected_names = ["a.txt", "b.txt"]
    expected_urls = [next_link]
    if recursive:
        pages.append(_graph_page([{"id": "3", "name": "c.txt", "file": {}}]))
        expected_names.append("c.txt")
        expected_urls.append("https://graph.microsoft.com/v1.0/drives/d/items/subfolder/children")
    client = GraphClient(lambda: {"access_token": "token", "token_type": "Bearer"})
    folder = client.drives["d"].items["f"]
    indexer = OnedriveIndexer(connection_config=Mock(), index_config=OnedriveIndexerConfig())

    with patch("requests.get", side_effect=pages) as mock_get:
        files = indexer.list_objects_sync(folder, recursive=recursive)

    assert [f.name for f in files] == expected_names
    assert [call.kwargs["url"] for call in mock_get.call_args_list[1:]] == expected_urls
