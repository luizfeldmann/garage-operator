"""Client-key permission reconciliation tests."""

from types import SimpleNamespace
from unittest.mock import Mock

import garage_admin_sdk
import kopf
import pytest
from garage_operator.garage_operator import GarageOperator
from garage_operator.models import GarageClientKeyBindingSpec
from kubernetes.client.exceptions import ApiException as K8sApiException


@pytest.fixture
def operator():
    """Create an operator with mocked Kubernetes and Garage APIs."""
    # Operator under test
    instance = GarageOperator.__new__(GarageOperator)
    instance.logger = Mock()

    # Mock K8s API
    # The client-key CRD is read from the Kubernetes custom objects
    instance.custom = Mock()

    # Mock Garage APIs
    # Garage bucket lookup and permission changes
    instance.api_buckets = Mock()
    instance.api_perm = Mock()

    return instance


@pytest.fixture
def binding():
    """Create kwargs for a client-key binding reconciliation event."""
    return SimpleNamespace(
        namespace="my-namespace",
        name="my-binding",
        spec=GarageClientKeyBindingSpec(
            bucket="my-bucket",
            clientKey="my-client-key",
            permissions={"read", "write"},
        ),
    )


class TestPermissions:
    """Tests for client-key permissions on Garage buckets."""

    def test_bucket_missing_raises_temporary_error(self, operator, binding):
        """Retry reconciliation while the requested bucket is unavailable."""
        # The client key exists and is ready in Kubernetes
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }

        # Garage reports the bucket as not found
        operator.api_buckets.get_bucket_info.side_effect = garage_admin_sdk.ApiException(status=404)

        # Inject the Kubernetes binding reconciliation event
        with pytest.raises(kopf.TemporaryError, match="bucket my-bucket does not exist"):
            operator.reconcile_binding(**vars(binding))

        # No permission changes are attempted without the bucket
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_client_key_missing_raises_temporary_error(self, operator, binding):
        """Retry reconciliation while the referenced client-key CRD is absent."""
        # Kubernetes reports that the client-key resource does not exist
        operator.custom.get_namespaced_custom_object.side_effect = K8sApiException(status=404)

        # Inject the Kubernetes binding reconciliation event
        with pytest.raises(kopf.TemporaryError, match="client key my-client-key not found"):
            operator.reconcile_binding(**vars(binding))

        # No permission changes are attempted without a client key
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_client_key_without_status_id_raises_temporary_error(self, operator, binding):
        """Retry reconciliation until the client-key status has an access-key ID."""
        # The client-key CRD exists but its controller has not populated status yet
        operator.custom.get_namespaced_custom_object.return_value = {"status": {}}

        # Inject the Kubernetes binding reconciliation event
        with pytest.raises(kopf.TemporaryError, match="client key my-client-key not found"):
            operator.reconcile_binding(**vars(binding))

        # No permission changes are attempted while the key is not ready
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_new_permissions_are_granted(self, operator, binding):
        """Grant requested permissions when the key has none on the bucket."""
        # The client key is ready and the bucket has no entry for it yet
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[],
        )

        # Inject the Kubernetes binding reconciliation event
        operator.reconcile_binding(**vars(binding))

        # Only the requested read and write permissions are granted
        operator.api_perm.allow_bucket_key.assert_called_once()
        request = operator.api_perm.allow_bucket_key.call_args.args[0]
        assert request.bucket_id == "garage-bucket-id"
        assert request.access_key_id == "client-key-id"
        assert request.permissions.owner is False
        assert request.permissions.read is True
        assert request.permissions.write is True

        # No permissions need to be revoked
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_removed_permission_is_revoked(self, operator, binding):
        """Revoke permissions removed from the binding spec."""
        # The client key currently has read and write access in Garage
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[
                SimpleNamespace(
                    access_key_id="client-key-id",
                    permissions=SimpleNamespace(read=True, write=True, owner=False),
                )
            ],
        )

        # The updated binding requests only read access
        binding.spec = GarageClientKeyBindingSpec(
            bucket="my-bucket",
            clientKey="my-client-key",
            permissions={"read"},
        )

        # Inject the Kubernetes binding reconciliation event
        operator.reconcile_binding(**vars(binding))

        # Only the removed write permission is revoked
        operator.api_perm.deny_bucket_key.assert_called_once()
        request = operator.api_perm.deny_bucket_key.call_args.args[0]
        assert request.bucket_id == "garage-bucket-id"
        assert request.access_key_id == "client-key-id"
        assert request.permissions.owner is False
        assert request.permissions.read is False
        assert request.permissions.write is True

        # No permissions need to be added
        operator.api_perm.allow_bucket_key.assert_not_called()

    def test_deleted_binding_revokes_all_permissions(self, operator, binding):
        """Revoke every current permission when the binding is deleted."""
        # The client key currently has all supported permissions on the bucket
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[
                SimpleNamespace(
                    access_key_id="client-key-id",
                    permissions=SimpleNamespace(read=True, write=True, owner=True),
                )
            ],
        )

        # Inject the Kubernetes binding deletion event
        operator.delete_binding(**vars(binding))

        # All currently granted permissions are revoked
        operator.api_perm.deny_bucket_key.assert_called_once()
        request = operator.api_perm.deny_bucket_key.call_args.args[0]
        assert request.bucket_id == "garage-bucket-id"
        assert request.access_key_id == "client-key-id"
        assert request.permissions.owner is True
        assert request.permissions.read is True
        assert request.permissions.write is True

        # Deletion never grants permissions
        operator.api_perm.allow_bucket_key.assert_not_called()

    def test_matching_permissions_are_unchanged(self, operator, binding):
        """Avoid API calls when Garage already matches the binding spec."""
        # The client key already has the requested read and write permissions
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[
                SimpleNamespace(
                    access_key_id="client-key-id",
                    permissions=SimpleNamespace(read=True, write=True, owner=False),
                )
            ],
        )

        # Inject a reconciliation event, including a periodic timer invocation
        operator.reconcile_binding(**vars(binding))

        # No permission changes are needed
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_deleted_binding_with_missing_client_key_is_noop(self, operator, binding):
        """Allow binding deletion after its client-key resource is gone."""
        # Kubernetes reports that the referenced client key has already been removed
        operator.custom.get_namespaced_custom_object.side_effect = K8sApiException(status=404)

        # Inject the Kubernetes binding deletion event
        operator.delete_binding(**vars(binding))

        # Deletion is idempotent and changes no Garage permissions
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_deleted_binding_with_missing_bucket_is_noop(self, operator, binding):
        """Allow binding deletion after its Garage bucket is gone."""
        # The client key is ready, but Garage reports that the bucket is absent
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.side_effect = garage_admin_sdk.ApiException(status=404)

        # Inject the Kubernetes binding deletion event
        operator.delete_binding(**vars(binding))

        # Deletion is idempotent and changes no Garage permissions
        operator.api_perm.allow_bucket_key.assert_not_called()
        operator.api_perm.deny_bucket_key.assert_not_called()

    def test_deny_failure_raises_temporary_error_and_skips_allow(self, operator, binding):
        """Stop the update and retry if revoking access fails."""
        # The desired change requires revoking owner and granting write
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[
                SimpleNamespace(
                    access_key_id="client-key-id",
                    permissions=SimpleNamespace(read=True, write=False, owner=True),
                )
            ],
        )
        binding.spec = GarageClientKeyBindingSpec(
            bucket="my-bucket",
            clientKey="my-client-key",
            permissions={"read", "write"},
        )

        # Garage rejects the revocation request
        operator.api_perm.deny_bucket_key.side_effect = garage_admin_sdk.ApiException(status=500)

        # Inject the Kubernetes reconciliation event and expect a retryable error
        with pytest.raises(kopf.TemporaryError, match="failed to apply bucket permissions"):
            operator.reconcile_binding(**vars(binding))

        # Allow is not attempted after the deny operation fails
        operator.api_perm.deny_bucket_key.assert_called_once()
        operator.api_perm.allow_bucket_key.assert_not_called()

    def test_allow_failure_raises_temporary_error(self, operator, binding):
        """Retry reconciliation if granting a permission fails in Garage."""
        # The client key currently has no permission on the bucket
        operator.custom.get_namespaced_custom_object.return_value = {
            "status": {"accessKeyId": "client-key-id"}
        }
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(
            id="garage-bucket-id",
            keys=[],
        )

        # Garage rejects the requested grant
        operator.api_perm.allow_bucket_key.side_effect = garage_admin_sdk.ApiException(status=500)

        # Inject the Kubernetes reconciliation event and expect a retryable error
        with pytest.raises(kopf.TemporaryError, match="failed to apply bucket permissions"):
            operator.reconcile_binding(**vars(binding))

        # The grant was attempted and no revocation was needed
        operator.api_perm.allow_bucket_key.assert_called_once()
        operator.api_perm.deny_bucket_key.assert_not_called()
