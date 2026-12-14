import base64
import logging
import os

import garage_admin_sdk
import kopf
from kubernetes import client, config
from kubernetes.client import V1ObjectMeta, V1Secret
from kubernetes.client.exceptions import ApiException as K8sApiException

from .constants import (
    _CRD_GROUP,
    _CRD_KIND_PLURAL_CLIENT_KEY,
    _CRD_VERSION,
)
from .models import (
    GarageBucketKeySpec,
    GarageClientKeyBindingSpec,
    GarageClientKeySpec,
    GarageClientKeyStatus,
    Permission,
)


class GarageOperator:
    """Operator for Garage"""

    def __init__(self):
        # Initialize logger
        self.logger = logging.getLogger(__name__)

        # Initialize core kubernetes API
        config.load_config()
        self.core = client.CoreV1Api()
        self.custom = client.CustomObjectsApi()

        # Connect to the garage
        garage_admin_url = os.environ["GARAGE_ADMIN_URL"]
        garage_admin_token = os.environ["GARAGE_ADMIN_TOKEN"]

        self.logger.info(
            "creating Garage admin client",
            extra={
                "url": garage_admin_url,
            },
        )

        garage_configuration = garage_admin_sdk.Configuration(
            host=garage_admin_url, access_token=garage_admin_token
        )

        garage_client = garage_admin_sdk.ApiClient(garage_configuration)
        self.api_keys = garage_admin_sdk.AccessKeyApi(garage_client)
        self.api_buckets = garage_admin_sdk.BucketApi(garage_client)
        self.api_perm = garage_admin_sdk.PermissionApi(garage_client)

    # Utils
    # -------------------------------------
    def _temporary(self, msg: str, e: Exception, **extra) -> kopf.TemporaryError:
        """Logs an error and returns a retryable kopf error to raise"""
        self.logger.error(msg, extra={"error": str(e), **extra})
        return kopf.TemporaryError(f"{msg}: {e}")

    # Bucket hooks
    # -------------------------------------
    def _get_garage_bucket_info(self, bucket_name: str):
        """Reads the bucket information from the Garage API"""
        try:
            return self.api_buckets.get_bucket_info(global_alias=bucket_name)
        except garage_admin_sdk.ApiException as e:
            # Not found
            if e.status == 404:
                return None
            # Actual error
            raise self._temporary(
                "failed to retrieve bucket information", e, bucket_name=bucket_name
            ) from e

    def _create_garage_bucket(self, bucket_name: str):
        """Creates a new bucket in Garage"""
        try:
            return self.api_buckets.create_bucket(
                garage_admin_sdk.CreateBucketRequest(global_alias=bucket_name)
            )
        except garage_admin_sdk.ApiException as e:
            raise self._temporary(
                "failed to create new bucket", e, bucket_name=bucket_name
            ) from e

    def _delete_garage_bucket(self, bucket_name: str):
        """Deletes a bucket from Garage"""
        try:
            bucket_info = self._get_garage_bucket_info(bucket_name)
            if bucket_info is None:
                return
            self.api_buckets.delete_bucket(id=bucket_info.id)
        except garage_admin_sdk.ApiException as e:
            # Not found, not an error, idempotent
            if e.status == 404:
                return
            # Actual error
            raise self._temporary(
                "failed to delete bucket", e, bucket_name=bucket_name
            ) from e

    def reconcile_bucket(
        self,
        namespace: str,
        name: str,
        spec: GarageBucketKeySpec,
    ):
        """Ensures the bucket exists"""
        bucket_info = self._get_garage_bucket_info(bucket_name=spec.bucket)
        if bucket_info is None:
            self._create_garage_bucket(bucket_name=spec.bucket)

    def delete_bucket(self, namespace: str, name: str, spec: GarageBucketKeySpec):
        """Drops a bucket"""
        # Never delete "Retain" buckets
        if spec.deletion_policy != "Delete":
            return
        self._delete_garage_bucket(bucket_name=spec.bucket)

    # Garage key helpers
    # -------------------------------------
    def _get_garage_key_info(
        self, key_id: str | None = None, key_name: str | None = None
    ):
        """
        Reads the key information from the Garage API.
        First reads by ID, and then fallback to name
        """
        try:
            key_info = None
            # Preferred lookup by ID
            if key_id is not None:
                try:
                    key_info = self.api_keys.get_key_info(
                        id=key_id, show_secret_key=True
                    )
                except garage_admin_sdk.ApiException as e:
                    # Not found is not treated as error
                    if e.status != 404:
                        raise

            # Fallback lookup by name
            if key_info is None and key_name is not None:
                key_info = self.api_keys.get_key_info(
                    search=key_name, show_secret_key=True
                )

            return key_info
        except garage_admin_sdk.ApiException as e:
            # Not found
            if e.status == 404:
                return None
            # Actual error
            raise self._temporary(
                "failed to retrieve client key information",
                e,
                key_id=key_id,
                key_name=key_name,
            ) from e

    def _create_garage_key(self, key_alias: str):
        """Creates a new client key in garage"""
        try:
            return self.api_keys.create_key(
                garage_admin_sdk.UpdateKeyRequestBody(
                    name=key_alias,
                    neverExpires=True,
                )
            )
        except garage_admin_sdk.ApiException as e:
            raise self._temporary(
                "failed to create client key", e, key_alias=key_alias
            ) from e

    def _delete_garage_key(self, key_id: str):
        """Deletes a client key stored in Garage"""
        try:
            self.api_keys.delete_key(id=key_id)
        except garage_admin_sdk.ApiException as e:
            extra = {
                "key_id": key_id,
            }
            if e.status == 404:
                # Key already did not exist
                # this is idempotent without error
                self.logger.info("client key already absent", extra=extra)
                return
            # Other errors are real
            raise self._temporary("failed to delete client key", e, **extra) from e

    # Secret helpers
    # -------------------------------------
    def _get_target_secret(self, secret_name: str, secret_namespace: str):
        """Reads the target secret"""
        # Read the secret manifest
        try:
            return self.core.read_namespaced_secret(
                name=secret_name,
                namespace=secret_namespace,
            )
        except K8sApiException as e:
            # Secret just wasn't found
            if e.status == 404:
                return None
            # Actual error
            raise self._temporary(
                "unable to access target secret",
                e,
                secret_name=secret_name,
                secret_namespace=secret_namespace,
            ) from e

    def _extract_target_secret(self, secret: V1Secret, ref_id: str, ref_token: str):
        """Dereferences the client key id and token"""
        # Extract contents
        key_id = None
        key_token = None

        # Extract the key ID
        if secret.data and ref_id in secret.data:
            data_encoded = secret.data[ref_id]
            key_id = base64.b64decode(data_encoded).decode("utf-8")

        # Extract the key token
        if secret.data and ref_token in secret.data:
            data_encoded = secret.data[ref_token]
            key_token = base64.b64decode(data_encoded).decode("utf-8")

        return key_id, key_token

    def _delete_target_secret(self, secret_name: str, secret_namespace: str):
        """Deletes the secret from kubernetes"""
        try:
            self.core.delete_namespaced_secret(
                name=secret_name, namespace=secret_namespace
            )
        except K8sApiException as e:
            # Idempotent deletion
            if e.status == 404:
                return
            # Log actual error
            raise self._temporary(
                "failed to delete secret", e, secret_name=secret_name
            ) from e

    def _is_owned(self, secret: V1Secret, uid: str) -> bool:
        """Checks if the secret is owned by this resource"""
        refs = secret.metadata.owner_references or []
        return any(r.uid == uid and r.controller for r in refs)

    # Client key hooks
    # -------------------------------------
    def reconcile_client_key(
        self,
        namespace: str,
        name: str,
        uid: str,
        body: kopf.Body,
        spec: GarageClientKeySpec,
        status: GarageClientKeyStatus,
        patch: kopf.Patch,
    ):
        """Ensures the client key exists and is valid"""
        extra = {
            "client_key_name": name,
            "namespace": namespace,
            "target_secret": spec.target_secret.name,
        }

        # Get the target secret
        secret = self._get_target_secret(
            secret_name=spec.target_secret.name,
            secret_namespace=namespace,
        )

        # Validate secret ownership
        if secret is not None and not self._is_owned(secret, uid):
            msg = "secret is not owned by the operator"
            self.logger.error(msg, extra=extra)
            raise kopf.PermanentError(f"{msg}: {namespace}.{secret.metadata.name}")

        # Extract secret data
        secret_key_id = None
        secret_key_token = None
        if secret is not None:
            secret_key_id, secret_key_token = self._extract_target_secret(
                secret=secret,
                ref_id=spec.target_secret.ref_key_id,
                ref_token=spec.target_secret.ref_key_secret,
            )

        # Try to use the secret to find the client key
        # Lookup order: ID stored in status, then ID in secret, then alias
        key_alias = f"{namespace}.{name}"
        key_info = self._get_garage_key_info(
            key_id=status.access_key_id or secret_key_id, key_name=key_alias
        )

        # Create the key if missing
        if key_info is None:
            key_info = self._create_garage_key(key_alias=key_alias)
            self.logger.info("created client key", extra=extra)

        # Format the data required to be in the secret
        string_data = {
            spec.target_secret.ref_key_id: key_info.access_key_id,
            spec.target_secret.ref_key_secret: key_info.secret_access_key,
        }

        # Must create token in Garage
        if secret is None:
            manifest = self.core.api_client.sanitize_for_serialization(
                V1Secret(
                    metadata=V1ObjectMeta(name=spec.target_secret.name),
                    type="Opaque",
                    string_data=string_data,
                )
            )
            kopf.adopt(manifest, owner=body)
            try:
                secret = self.core.create_namespaced_secret(
                    namespace=namespace, body=manifest
                )
                self.logger.info("created k8s secret", extra=extra)
            except K8sApiException as e:
                raise self._temporary("failed to create k8s secret", e, **extra) from e
        # If secret exists, we can update it
        elif (
            secret_key_id != key_info.access_key_id
            or secret_key_token != key_info.secret_access_key
        ):
            # Update existing secret in case ID or key changed
            try:
                secret = self.core.patch_namespaced_secret(
                    name=spec.target_secret.name,
                    namespace=namespace,
                    body={"stringData": string_data},
                )
            except K8sApiException as e:
                raise self._temporary("failed to patch k8s secret", e, **extra) from e

        # Record the key ID so that bindings need not dereference the secret
        patch.status.update(
            GarageClientKeyStatus(access_key_id=key_info.access_key_id).model_dump(
                by_alias=True
            )
        )

    def delete_client_key(
        self,
        namespace: str,
        name: str,
        uid: str,
        spec: GarageClientKeySpec,
        status: GarageClientKeyStatus,
    ):
        """Drops a client key"""

        # Find the reference secret
        extra = {
            "client_key_name": name,
            "client_key_namespace": namespace,
        }
        secret = self._get_target_secret(
            secret_name=spec.target_secret.name,
            secret_namespace=namespace,
        )

        # Never touch (or trust) a secret that is not ours
        if secret is not None and not self._is_owned(secret, uid):
            self.logger.warning("secret is not owned by the operator", extra=extra)
            secret = None  # Ignore it

        # Get the key ID from the status or from the existing secret
        key_id = status.access_key_id
        if key_id is None and secret is not None:
            key_id, _ = self._extract_target_secret(
                secret=secret,
                ref_id=spec.target_secret.ref_key_id,
                ref_token=spec.target_secret.ref_key_secret,
            )

        # Falls back to the namespace.name alias if the ID is unknown or stale
        key_name = f"{namespace}.{name}"
        key_info = self._get_garage_key_info(key_id=key_id, key_name=key_name)

        # Drop the key ID in Garage
        if key_info is not None:
            extra["key_id"] = key_info.access_key_id
            self._delete_garage_key(key_id=key_info.access_key_id)
            self.logger.info("client key removed", extra=extra)

        # Secret deleted last, so the link to the key survives a failed attempt
        if secret is not None:
            self._delete_target_secret(
                secret_name=spec.target_secret.name, secret_namespace=namespace
            )
            self.logger.info("secret deleted", extra=extra)

    # Client key hooks
    # -------------------------------------
    def _get_client_key_status(self, namespace: str, key_name: str):
        """Reads the client key resource status"""
        try:
            client_key_manifest = self.custom.get_namespaced_custom_object(
                _CRD_GROUP,
                _CRD_VERSION,
                namespace,
                _CRD_KIND_PLURAL_CLIENT_KEY,
                key_name,
            )
        except K8sApiException as e:
            # Simply not found
            if e.status == 404:
                return None
            raise self._temporary(
                "failed to read client key resource", e, client_key=key_name
            ) from e

        client_key_status = GarageClientKeyStatus.model_validate(
            client_key_manifest.get("status") or {}
        )
        return client_key_status

    def _current_permissions(self, bucket_info, key_id: str) -> set[Permission]:
        """Permissions the key currently has on the bucket"""
        entry = next(
            (k for k in bucket_info.keys if k.access_key_id == key_id),
            None,
        )

        if entry is None:
            return set()

        return {
            p
            for p in ("read", "write", "owner")
            if getattr(entry.permissions, p, False)
        }

    def _get_permissions_modifier(self, permissions: set[Permission]):
        """Converts the array of permissions to the set boolean flags"""
        return garage_admin_sdk.ApiBucketKeyPerm(
            owner="owner" in permissions,
            read="read" in permissions,
            write="write" in permissions,
        )

    def _apply_permissions_delta(
        self,
        bucket_id: str,
        access_key_id: str,
        current: set[Permission],
        desired: set[Permission],
    ):
        """Applies the delta permissions so current becomes desired"""
        delta_allow = desired - current
        delta_deny = current - desired

        try:
            # Deny first, for least access principle
            if delta_deny:
                deny_request = garage_admin_sdk.BucketKeyPermChangeRequest(
                    bucketId=bucket_id,
                    accessKeyId=access_key_id,
                    permissions=self._get_permissions_modifier(delta_deny),
                )
                self.api_perm.deny_bucket_key(deny_request)
            # Allow only after initial deny succeeds
            if delta_allow:
                allow_request = garage_admin_sdk.BucketKeyPermChangeRequest(
                    bucketId=bucket_id,
                    accessKeyId=access_key_id,
                    permissions=self._get_permissions_modifier(delta_allow),
                )
                self.api_perm.allow_bucket_key(allow_request)

        except garage_admin_sdk.ApiException as e:
            raise self._temporary(
                "failed to apply bucket permissions", e, bucketId=bucket_id
            ) from e

    def reconcile_binding(
        self,
        namespace: str,
        name: str,
        spec: GarageClientKeyBindingSpec,
    ):
        """Ensures the key has exactly the requested permissions on the bucket"""
        # Get the client key ID
        client_key_status = self._get_client_key_status(namespace, spec.client_key)
        if client_key_status is None or client_key_status.access_key_id is None:
            raise kopf.TemporaryError(
                f"client key {spec.client_key} not found or not ready yet"
            )

        # Get the bucket info
        bucket_info = self._get_garage_bucket_info(spec.bucket)
        if bucket_info is None:
            raise kopf.TemporaryError(f"bucket {spec.bucket} does not exist yet")

        # Patch permissions
        self._apply_permissions_delta(
            bucket_id=bucket_info.id,
            access_key_id=client_key_status.access_key_id,
            current=self._current_permissions(
                bucket_info, client_key_status.access_key_id
            ),
            desired=spec.permissions,
        )

    def delete_binding(
        self, namespace: str, name: str, spec: GarageClientKeyBindingSpec
    ):
        """Revokes the permissions of the key on the bucket"""
        client_key_status = self._get_client_key_status(namespace, spec.client_key)
        if client_key_status is None or client_key_status.access_key_id is None:
            return  # Client key is gone

        bucket_info = self._get_garage_bucket_info(spec.bucket)
        if bucket_info is None:
            return  # Bucket is gone

        # Set permissions to empty set
        self._apply_permissions_delta(
            bucket_id=bucket_info.id,
            access_key_id=client_key_status.access_key_id,
            current=self._current_permissions(
                bucket_info, client_key_status.access_key_id
            ),
            desired=set(),  # Revoke all
        )
