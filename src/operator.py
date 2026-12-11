import base64
import logging
import os
from urllib.parse import urljoin

import garage_admin_sdk
import kopf
from kubernetes import client, config
from kubernetes.client import V1ObjectMeta, V1Secret
from kubernetes.client.exceptions import ApiException as K8sApiException

from .models import GarageBucketKeySpec, GarageClientKeySpec, Permission


class GarageOperator:
    """Operator for Garage"""

    def __init__(self):
        # Initialize logger
        self.logger = logging.getLogger(__name__)

        # Initialize core kubernetes API
        config.load_config()
        self.core = client.CoreV1Api()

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
            host=urljoin(garage_admin_url, "/v1"), access_token=garage_admin_token
        )

        garage_client = garage_admin_sdk.ApiClient(garage_configuration)
        self.api_keys = garage_admin_sdk.AccessKeyApi(garage_client)
        self.api_buckets = garage_admin_sdk.BucketApi(garage_client)
        self.api_perm = garage_admin_sdk.PermissionApi(garage_client)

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
            extra = {
                "bucket_name": bucket_name,
                "error": str(e),
            }
            msg = "failed to retrieve bucket information"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def _create_garage_bucket(self, bucket_name: str):
        """Creates a new bucket in Garage"""
        try:
            return self.api_buckets.create_bucket(
                garage_admin_sdk.CreateBucketRequest(global_alias=bucket_name)
            )
        except garage_admin_sdk.ApiException as e:
            extra = {
                "bucket_name": bucket_name,
                "error": str(e),
            }
            msg = "failed to create new bucket"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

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
            extra = {
                "bucket_name": bucket_name,
                "error": str(e),
            }
            msg = "failed to delete bucket"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def reconcile_bucket(
        self,
        namespace: str,
        name: str,
        body: kopf.Body,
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

    # Client key hooks
    # -------------------------------------
    def _get_garage_key_info(self, key_id: str | None, key_name: str | None):
        """Reads the key information from the Garage API"""
        try:
            if key_id is not None:
                return self.api_keys.get_key_info(id=key_id, show_secret_key=True)
            elif key_name is not None:
                return self.api_keys.get_key_info(search=key_id, show_secret_key=True)
            raise RuntimeError("invalid key search arguments")
        except garage_admin_sdk.ApiException as e:
            # Not found
            if e.status == 404:
                return None
            # Actual error
            extra = {
                "key_id": key_id,
                "error": str(e),
            }
            msg = "failed to retrieve client key information"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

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
            msg = "failed to create client key"
            self.logger.error(msg, extra={"error": str(e), "key_alias": key_alias})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def _delete_garage_key(self, key_id: str):
        """Deletes a client key stored in Garage"""
        try:
            self.api_keys.delete_key(id=key_id)
        except garage_admin_sdk.ApiException as e:
            extra = {
                "key_id": key_id,
                "error": str(e),
            }
            if e.status == 404:
                # Key already did not exist
                # this is idempotent without error
                self.logger.info("client key already absent", extra=extra)
            else:
                # Other errors are real
                msg = "failed to delete client key"
                self.logger.error(msg, extra={"error": str(e), **extra})
                raise kopf.TemporaryError(f"{msg}: {e}") from e

    def _get_target_secret(self, secret_name: str, secret_namespace: str):
        """Reads the target secret"""
        # Read the secret manifest
        extra = {
            "secret_name": secret_name,
            "secret_namespace": secret_namespace,
        }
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
            msg = "unable to access target secret"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def _format_secret_data(
        self, ref_id: str, client_id: str, ref_token, client_token: str
    ):
        """Formats the secret data dictionary"""
        return {ref_id: client_id, ref_token: client_token}

    def _patch_target_secret(
        self,
        secret_name: str,
        secret_namespace: str,
        string_data: dict,
    ):
        """Updates the target secret"""
        return self.core.patch_namespaced_secret(
            name=secret_name,
            namespace=secret_namespace,
            body={"stringData": string_data},
        )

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
        extra = {"secret_name": secret_name, "secret_namespace": secret_namespace}

        try:
            self.core.delete_namespaced_secret(
                name=secret_name, namespace=secret_namespace
            )
        except Exception as e:
            msg = "failed to delete secret"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def _get_permissions_modifier(self, permissions: set[Permission]):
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
            if delta_allow:
                allow_request = garage_admin_sdk.BucketKeyPermChangeRequest(
                    bucketId=bucket_id,
                    accessKeyId=access_key_id,
                    permissions=self._get_permissions_modifier(delta_allow),
                )
                self.api_perm.allow_bucket_key(allow_request)
            if delta_deny:
                deny_request = garage_admin_sdk.BucketKeyPermChangeRequest(
                    bucketId=bucket_id,
                    accessKeyId=access_key_id,
                    permissions=self._get_permissions_modifier(delta_deny),
                )
                self.api_perm.deny_bucket_key(deny_request)
        except Exception as e:
            extra = {"bucketId": bucket_id}
            msg = "failed to apply bucket permissions"
            self.logger.error(msg, extra={"error": str(e), **extra})
            raise kopf.TemporaryError(f"{msg}: {e}") from e

    def reconcile_client_key(
        self,
        namespace: str,
        name: str,
        body: kopf.Body,
        spec: GarageClientKeySpec,
    ):
        """Ensures the client key exists and is valid"""
        # Checks that the bucket exists
        extra = {
            "name": name,
            "namespace": namespace,
            "bucket": spec.bucket,
            "target_secret": spec.target_secret.name,
        }

        bucket_info = self._get_garage_bucket_info(bucket_name=spec.bucket)
        if bucket_info is None:
            msg = "bucket does not exist yet, will retry key creation later"
            self.logger.error(msg, extra=extra)
            raise kopf.TemporaryError(msg)

        key_alias = f"{namespace}.{name}"

        # Get the target secret
        key_info: garage_admin_sdk.GetKeyInfoResponse | None
        secret = self._get_target_secret(
            secret_name=spec.target_secret.name,
            secret_namespace=namespace,
        )

        # Must create token in Garage if we cannot associate it with a secret
        if secret is None:
            key_info = self._create_garage_key(key_alias=key_alias)
            key_id = key_info.access_key_id
            key_token = key_info.secret_access_key

            # Now create the secret using that token
            try:
                string_data = self._format_secret_data(
                    ref_id=spec.target_secret.ref_key_id,
                    client_id=key_id,
                    ref_token=spec.target_secret.ref_key_secret,
                    client_token=key_token,
                )
                secret_manifest = self.core.api_client.sanitize_for_serialization(
                    V1Secret(
                        metadata=V1ObjectMeta(name=spec.target_secret.name),
                        type="Opaque",
                        string_data=string_data,
                    )
                )
                kopf.adopt(
                    secret_manifest,
                    owner=body,
                )
                secret = self.core.create_namespaced_secret(
                    namespace=namespace, body=secret_manifest
                )
                self.logger.info("created client key and secret", extra=extra)
            except K8sApiException:
                # Dont leak the client key we just created
                self._delete_garage_key(key_id=key_id)
                # Log the issue
                msg = "failed to create k8s secret"
                self.logger.error(msg, extra=extra)
                raise kopf.TemporaryError(msg)

        # If secret exists, we can try to locate existing key in Garage
        else:  # secret is not None
            prev_key_id, prev_key_token = self._extract_target_secret(
                secret=secret,
                ref_id=spec.target_secret.ref_key_id,
                ref_token=spec.target_secret.ref_key_secret,
            )

            # Create key if it doesn't exist
            key_info = self._get_garage_key_info(key_id=prev_key_id)
            if key_info is None:
                key_info = self._create_garage_key(key_alias=key_alias)
            new_key_id = key_info.access_key_id
            new_key_token = key_info.secret_access_key

            # Update existing secret in case ID or key changed
            if prev_key_id != new_key_id or prev_key_token != new_key_token:
                string_data = self._format_secret_data(
                    ref_id=spec.target_secret.ref_key_id,
                    client_id=new_key_id,
                    ref_token=spec.target_secret.ref_key_secret,
                    client_token=new_key_token,
                )
                try:
                    secret = self._patch_target_secret(
                        secret_name=spec.target_secret.name,
                        secret_namespace=namespace,
                        string_data=string_data,
                    )
                except K8sApiException:
                    # Dont leak the key we just created
                    if prev_key_id != new_key_id:
                        self._delete_garage_key(key_id=new_key_id)
                    raise

        # At this point, the garage key and the k8s secret must match
        assert key_info is not None
        assert secret is not None

        # Calculate current versus desired permissions
        bucket_key_info = next(
            (k for k in bucket_info.keys if k.access_key_id == key_info.access_key_id),
            None,
        )

        current_permissions: set[Permission] = set()
        if bucket_key_info is not None:
            current_permissions = {
                p
                for p in ("read", "write", "owner")
                if getattr(bucket_key_info.permissions, p, False)
            }

        # Apply permissions delta
        self._apply_permissions_delta(
            bucket_id=bucket_info.id,
            access_key_id=key_info.access_key_id,
            current=current_permissions,
            desired=spec.permissions,
        )

    def delete_client_key(self, namespace: str, name: str, spec: GarageClientKeySpec):
        """Drops a client key"""

        # Find the reference secret
        extra = {
            "cliet_key_name": name,
            "client_key_namespace": namespace,
        }
        secret = self._get_target_secret(
            secret_name=spec.target_secret.name,
            secret_namespace=namespace,
        )

        # Get the key ID from the existing secret
        key_id = None
        if secret is not None:
            key_id = self._extract_target_secret(
                secret=secret,
                ref_id=spec.target_secret.ref_key_id,
                ref_token=spec.target_secret.ref_key_secret,
            )

        # Get key ID by searching from the namespace/name alias
        # Fallback for secret with missing key, or secret not found
        if key_id is None:
            key_info = self._get_garage_key_info(key_name=f"{namespace}.{name}")
            if key_info is not None:
                key_id = key_info.access_key_id

        # Drop the key ID in Garage
        if key_id is not None:
            extra["key_id"] = key_id
            self._delete_garage_key(key_id=key_id)
            self.logger.info("client key removed successfully", extra=extra)

        # Drop the managed secret in k8s
        # Must be done last, to allow recovering the link to the client ID
        if secret is None:
            # Secret already did not exist
            # Deleting is idempotent
            self.logger.info("target secret already absent", extra=extra)
        else:
            self._delete_target_secret(
                secret_name=spec.target_secret.name, secret_namespace=namespace
            )
            self.logger.info("secret deleted", extra=extra)
