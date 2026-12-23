"""Client-key reconciliation tests."""

import base64
from types import SimpleNamespace
from unittest.mock import Mock, call

import garage_admin_sdk
import kopf
import pytest
from garage_operator.garage_operator import GarageOperator
from garage_operator.models import GarageClientKeySpec, GarageClientKeyStatus
from kubernetes.client.exceptions import ApiException as K8sApiException


@pytest.fixture
def operator(monkeypatch):
    """Create an operator with mocked Kubernetes and Garage APIs."""
    # The operator under test
    instance = GarageOperator.__new__(GarageOperator)
    instance.logger = Mock()

    # K8s APIs
    instance.core = Mock()

    def serialize_secret(secret):
        """Serialize a secret."""
        return {
            "metadata": {"name": secret.metadata.name},
            "type": secret.type,
            "stringData": secret.string_data,
        }

    instance.core.api_client.sanitize_for_serialization.side_effect = serialize_secret

    # Garage client keys APIs
    instance.api_keys = Mock()

    # Kopf mocks
    instance.adopt_mock = Mock()
    monkeypatch.setattr("garage_operator.garage_operator.kopf.adopt", instance.adopt_mock)

    return instance


@pytest.fixture
def client_key():
    """Create the reconciliation kwargs for a client-key resource."""
    return SimpleNamespace(
        namespace="my-namespace",
        name="my-client-key",
        uid="client-key-uid",
        body={
            "apiVersion": "automation.internal/v1alpha1",
            "kind": "GarageClientKey",
            "metadata": {
                "name": "my-client-key",
                "namespace": "my-namespace",
                "uid": "client-key-uid",
            },
        },
        spec=GarageClientKeySpec(
            targetSecret={
                "name": "my-client-key-secret",
                "targetAccessKeyId": "accessKeyId",
                "targetSecretAccessKey": "secretAccessKey",
            }
        ),
        status=GarageClientKeyStatus(),
        # Reconcile functions take a "patch" mutator object to receive the reconcile updates
        patch=Mock(),
    )


def _target_secret(client_key, key_id, token, owner_uid=None):
    """Build a Kubernetes Secret response, owned by the resource by default."""
    if owner_uid is None:
        owner_uid = client_key.uid

    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=client_key.spec.target_secret.name,
            owner_references=[SimpleNamespace(uid=owner_uid, controller=True)],
        ),
        data={
            client_key.spec.target_secret.ref_key_id: base64.b64encode(key_id.encode()).decode(),
            client_key.spec.target_secret.ref_key_secret: base64.b64encode(token.encode()).decode(),
        },
    )


class TestClientKeys:
    """Tests for client keys."""

    def test_client_key_and_secret_created(self, operator, client_key):
        """Create both the Garage key and Secret when neither exists."""
        # The target Secret does not exist in K8s
        operator.core.read_namespaced_secret.side_effect = K8sApiException(status=404)

        # The client key does not exist in Garage
        operator.api_keys.get_key_info.return_value = None

        # Garage API will be invoked to return a new key
        operator.api_keys.create_key.return_value = SimpleNamespace(
            access_key_id="new-key-id", secret_access_key="new-key-token"
        )

        # Inject the Kubernetes reconciliation event
        operator.reconcile_client_key(**vars(client_key))

        # Garage is searched by the resource alias
        operator.api_keys.get_key_info.assert_called_once_with(
            search=f"{client_key.namespace}.{client_key.name}",
            show_secret_key=True,
        )

        # A new client key is created because it was not found in the search
        operator.api_keys.create_key.assert_called_once()
        request = operator.api_keys.create_key.call_args.args[0]
        assert request.name == f"{client_key.namespace}.{client_key.name}"

        # The target Secret is created with the new key credentials and adopted
        operator.core.create_namespaced_secret.assert_called_once()
        manifest = operator.core.create_namespaced_secret.call_args.kwargs["body"]
        assert operator.core.create_namespaced_secret.call_args.kwargs["namespace"] == (
            client_key.namespace
        )
        assert manifest["stringData"] == {
            # These match the return value of api_keys.create_key
            client_key.spec.target_secret.ref_key_id: "new-key-id",
            client_key.spec.target_secret.ref_key_secret: "new-key-token",
        }

        # Kopf adopt was called,
        # i.e. the new secred becomes a child of the client key CRD instance
        operator.adopt_mock.assert_called_once_with(manifest, owner=client_key.body)

        # The new Garage key ID is recorded in status of the client key CRD instance in k8s
        # The "patch" mutator is used to avoid a reconciliation loop
        client_key.patch.status.update.assert_called_once_with({"accessKeyId": "new-key-id"})

    def test_existing_client_key_and_secret_are_unchanged(self, operator, client_key):
        """Leave a matching Garage key and owned Secret unchanged."""
        # The client key CRD under reconciliation
        # contains a reference to an existing client key in Garage
        client_key.status = GarageClientKeyStatus(accessKeyId="existing-key-id")

        # The owned Secret already exists in K8s
        operator.core.read_namespaced_secret.return_value = _target_secret(
            client_key,
            key_id="existing-key-id",
            token="existing-key-token",
        )

        # When searched, Garage returns an existing client key with matching ID and token
        operator.api_keys.get_key_info.return_value = SimpleNamespace(
            access_key_id="existing-key-id", secret_access_key="existing-key-token"
        )

        # Inject the Kubernetes reconciliation event
        operator.reconcile_client_key(**vars(client_key))

        # Garage is queried by status ID
        # Status ID is used as preferential search key
        operator.api_keys.get_key_info.assert_called_once_with(
            id="existing-key-id",
            show_secret_key=True,
        )

        # No new key is created because the search for existing key succeeds
        operator.api_keys.create_key.assert_not_called()

        # The matching target Secret is neither created nor patched
        operator.core.create_namespaced_secret.assert_not_called()
        operator.core.patch_namespaced_secret.assert_not_called()
        operator.adopt_mock.assert_not_called()

    def test_existing_garage_key_missing_secret(self, operator, client_key):
        """Create the target Secret when the Garage key already exists but secret doesn't."""
        # A client key was previously created
        # and it's ID referenced in the Status of the CRD instance
        client_key.status = GarageClientKeyStatus(accessKeyId="existing-key-id")

        # Garage can find the requested key ID
        operator.api_keys.get_key_info.return_value = SimpleNamespace(
            access_key_id="existing-key-id", secret_access_key="existing-key-token"
        )

        # The target Secret does not exist
        # maybe secret creation failed in a previous attempt
        # or it was deleted by the user
        operator.core.read_namespaced_secret.side_effect = K8sApiException(status=404)

        # Inject the Kubernetes reconciliation event
        operator.reconcile_client_key(**vars(client_key))

        # Garage is queried by status ID
        operator.api_keys.get_key_info.assert_called_once_with(
            id="existing-key-id",
            show_secret_key=True,
        )

        # No new key is created, because it already exists
        operator.api_keys.create_key.assert_not_called()

        # The target Secret is created with the existing Garage credentials
        operator.core.create_namespaced_secret.assert_called_once()
        manifest = operator.core.create_namespaced_secret.call_args.kwargs["body"]
        assert manifest["stringData"] == {
            # These are the values returned by api_keys.get_key_info
            client_key.spec.target_secret.ref_key_id: "existing-key-id",
            client_key.spec.target_secret.ref_key_secret: "existing-key-token",
        }

        # The new secret becomes a child of the CRD instance
        operator.adopt_mock.assert_called_once_with(manifest, owner=client_key.body)

    def test_existing_secret_repaired_from_garage(self, operator, client_key):
        """Patch an owned Secret when its credentials differ from Garage."""
        # A client key ID is referenced in the status
        client_key.status = GarageClientKeyStatus(accessKeyId="existing-key-id")

        # Garage contains a client key with that ID
        operator.api_keys.get_key_info.return_value = SimpleNamespace(
            access_key_id="existing-key-id",
            # this is not the same token as stored in the k8s secret:
            secret_access_key="current-key-token",
        )

        # The owned Secret has the correct ID but an outdated token
        operator.core.read_namespaced_secret.return_value = _target_secret(
            client_key,
            key_id="existing-key-id",
            # This token does not match Garage's
            token="outdated-key-token",
        )

        # Inject the Kubernetes reconciliation event
        operator.reconcile_client_key(**vars(client_key))

        # The existing Secret is patched with Garage's current credentials
        operator.core.patch_namespaced_secret.assert_called_once_with(
            name=client_key.spec.target_secret.name,
            namespace=client_key.namespace,
            body={
                "stringData": {
                    # The source of truth is Garage, i.e. the return value of get_key_info
                    client_key.spec.target_secret.ref_key_id: "existing-key-id",
                    client_key.spec.target_secret.ref_key_secret: "current-key-token",
                }
            },
        )

        # No Garage key is created, because it already exists
        operator.api_keys.create_key.assert_not_called()

        # No Kubernetes Secret is created, the existing secret is only patched
        operator.core.create_namespaced_secret.assert_not_called()

    def test_missing_garage_key_recreated_and_secret_updated(self, operator, client_key):
        """Recreate a missing Garage key and update its owned Secret."""
        # The manifest references an ID which no longer exists in Garage
        old_key_id = "deleted-key-id"
        client_key.status = GarageClientKeyStatus(accessKeyId=old_key_id)

        # The owned Secret still contains credentials for the deleted key
        operator.core.read_namespaced_secret.return_value = _target_secret(
            client_key,
            key_id=old_key_id,
            token="deleted-key-token",
        )

        # The old key ID is absent from Garage
        operator.api_keys.get_key_info.side_effect = [
            garage_admin_sdk.ApiException(status=404),
            None,
        ]

        # Garage server will be requested to create a new ID/token pair
        operator.api_keys.create_key.return_value = SimpleNamespace(
            access_key_id="replacement-key-id", secret_access_key="replacement-key-token"
        )

        # Inject the Kubernetes reconciliation event
        operator.reconcile_client_key(**vars(client_key))

        # Garage is checked by ID and alias before a replacement key is created
        assert operator.api_keys.get_key_info.call_args_list == [
            # Queried by the ID saved in the Status
            call(id=old_key_id, show_secret_key=True),
            # Queries by object name and namespace
            call(search=f"{client_key.namespace}.{client_key.name}", show_secret_key=True),
        ]

        # Because not found, eventually a new key is created in Garage
        operator.api_keys.create_key.assert_called_once()

        # The existing Secret is patched with the replacement credentials
        operator.core.patch_namespaced_secret.assert_called_once_with(
            name=client_key.spec.target_secret.name,
            namespace=client_key.namespace,
            body={
                "stringData": {
                    # These are the values from create_key call
                    client_key.spec.target_secret.ref_key_id: "replacement-key-id",
                    client_key.spec.target_secret.ref_key_secret: "replacement-key-token",
                }
            },
        )

        # Update existing secret, no new creation
        operator.core.create_namespaced_secret.assert_not_called()

        # The replacement Garage key ID is recorded in status via a patch
        client_key.patch.status.update.assert_called_once_with(
            {"accessKeyId": "replacement-key-id"}
        )

    def test_secret_not_owned_by_client_key(self, operator, client_key):
        """Reject a target Secret that is not owned by this client key."""
        # The target Secret exists but belongs to another resource
        operator.core.read_namespaced_secret.return_value = _target_secret(
            client_key,
            key_id="untrusted-key-id",
            token="untrusted-key-token",
            owner_uid="another-client-key-uid",
        )

        # Inject the Kubernetes reconciliation event and expect rejection
        with pytest.raises(kopf.PermanentError, match="secret is not owned"):
            operator.reconcile_client_key(**vars(client_key))

        # Garage is never queried or changed, and the Secret is never changed
        # Essentially, we refuse to touch the untrusted object
        operator.api_keys.get_key_info.assert_not_called()
        operator.api_keys.create_key.assert_not_called()
        operator.core.patch_namespaced_secret.assert_not_called()
        operator.core.create_namespaced_secret.assert_not_called()
