"""Exercise Garage S3 permissions through the operator in kind."""

import base64
import logging
import os
import socket
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import boto3
import pytest
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from .constants import (
    _CRD_GROUP,
    _CRD_KIND_BUCKET,
    _CRD_KIND_CLIENT_KEY,
    _CRD_KIND_KEY_BINDING,
    _CRD_KIND_PLURAL_BUCKET,
    _CRD_KIND_PLURAL_CLIENT_KEY,
    _CRD_KIND_PLURAL_KEY_BINDING,
    _CRD_VERSION,
)

logger = logging.getLogger(__name__)


def _wait_for[T](
    callback: Callable[[], T | None],
    timeout: float = 120,
    interval: float = 1,
) -> T:
    """Poll a callback until it returns a non-None value or time out."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = callback()
        if result is not None:
            return result
        time.sleep(interval)

    raise TimeoutError(f"Callback did not return a value within {timeout} seconds")


def _make_id() -> str:
    """Return a unique hexadecimal UUID."""
    return uuid.uuid4().hex


def make_s3_client(client_key_id: str, client_key_token: str) -> BaseClient:
    """Wait for the configured Garage endpoint and create an authenticated S3 client."""
    # Get connection arguments from environment
    endpoint = os.environ["GARAGE_S3_ENDPOINT"]
    region = os.environ["GARAGE_S3_REGION"]

    # Separate hostname and port for connection test
    parsed_endpoint = urlparse(endpoint)
    hostname = parsed_endpoint.hostname
    if hostname is None:
        raise ValueError(f"Invalid Garage S3 endpoint: {endpoint}")
    port = parsed_endpoint.port or (443 if parsed_endpoint.scheme == "https" else 80)

    def is_reachable() -> bool | None:
        """Connect to the endpoint to check reachability."""
        try:
            with socket.create_connection((hostname, port), timeout=1):
                return True
        except OSError:
            return None

    # Poll untill the S3 endpoint is reachable
    _wait_for(is_reachable)

    # Make the S3 client
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=client_key_id,
        aws_secret_access_key=client_key_token,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def put_object_wait(
    s3_client: BaseClient,
    bucket: str,
    key: str,
    body: bytes,
) -> dict[str, Any]:
    """Retry an object write while bucket creation or permission reconciliation completes."""
    logger.info("Waiting to write s3://%s/%s", bucket, key)
    pending_logged = False

    def put() -> dict[str, Any] | None:
        nonlocal pending_logged
        try:
            result = s3_client.put_object(Bucket=bucket, Key=key, Body=body)
        except ClientError as error:
            error_code = error.response["Error"]["Code"]
            if error_code in {"AccessDenied", "NoSuchBucket"}:
                if not pending_logged:
                    logger.info(
                        "S3 write s3://%s/%s is pending: %s",
                        bucket,
                        key,
                        error_code,
                    )
                    pending_logged = True
                return None
            raise
        logger.info("Wrote s3://%s/%s", bucket, key)
        return result

    return _wait_for(put)


def get_object_wait(s3_client: BaseClient, bucket: str, key: str) -> bytes:
    """Retry an object read while permission reconciliation completes."""
    logger.info("Waiting to read s3://%s/%s", bucket, key)
    pending_logged = False

    def get() -> bytes | None:
        nonlocal pending_logged
        try:
            response = s3_client.get_object(Bucket=bucket, Key=key)
        except ClientError as error:
            error_code = error.response["Error"]["Code"]
            if error_code == "AccessDenied":
                if not pending_logged:
                    logger.info(
                        "S3 read s3://%s/%s is pending: %s",
                        bucket,
                        key,
                        error_code,
                    )
                    pending_logged = True
                return None
            raise
        try:
            body = response["Body"].read()
        finally:
            response["Body"].close()
        logger.info("Read s3://%s/%s", bucket, key)
        return body

    return _wait_for(get)


@dataclass(frozen=True)
class KubernetesApis:
    """Named Kubernetes API clients used by the E2E tests."""

    core: client.CoreV1Api
    custom: client.CustomObjectsApi


@pytest.fixture(scope="session")
def kubernetes_apis() -> KubernetesApis:
    """Load Kubernetes configuration and provide core and custom-object APIs."""
    config.load_kube_config()
    return KubernetesApis(
        core=client.CoreV1Api(),
        custom=client.CustomObjectsApi(),
    )


def _wait_secret(
    core: client.CoreV1Api,
    namespace: str,
    secret_name: str,
) -> client.V1Secret:
    """Wait for a namespaced Secret and return it."""
    logger.info("Waiting for Secret %s/%s", namespace, secret_name)

    def get_secret() -> client.V1Secret | None:
        """Read the requested secret fron k8s."""
        try:
            return core.read_namespaced_secret(secret_name, namespace)
        except ApiException as error:
            if error.status == 404:
                return None
            raise

    # Poll until the secret becomes available
    secret = _wait_for(get_secret)
    logger.info("Observed Secret %s/%s", namespace, secret_name)
    return secret


def _secret_get_data(secret: client.V1Secret, key_name: str) -> str:
    """Get and base64-decode one value from Kubernetes Secret data."""
    if secret.data is None:
        raise ValueError(f"Secret {secret.metadata.name} has no data")
    return base64.b64decode(secret.data[key_name]).decode("utf-8")


@dataclass
class ClientKeySecret:
    """Client key resource and credentials from its target Secret."""

    client_key_object: dict[str, Any]
    secret_object: client.V1Secret
    client_key_id: str
    client_key_token: str


@contextmanager
def _using_custom_object(
    custom: client.CustomObjectsApi,
    namespace: str,
    name: str,
    group: str,
    version: str,
    kind: str,
    plural: str,
    spec: dict[str, Any],
) -> Iterator[dict[str, Any]]:
    """Create a custom object for the context and delete it on exit."""
    # Format the object body
    body = {
        "apiVersion": f"{group}/{version}",
        "kind": kind,
        "metadata": {"name": name},
        "spec": spec,
    }
    created = False

    try:
        # Create the object in k8s
        logger.info(
            "Creating %s/%s in namespace %s",
            kind,
            name,
            namespace,
        )
        custom.create_namespaced_custom_object(
            group,
            version,
            namespace,
            plural,
            body,
        )
        created = True

        def get_object() -> dict[str, Any] | None:
            """Read the custom object created in k8s."""
            try:
                return custom.get_namespaced_custom_object(
                    group,
                    version,
                    namespace,
                    plural,
                    name,
                )
            except ApiException as error:
                if error.status == 404:
                    return None
                raise

        # Poll until it becomes available
        resource = _wait_for(get_object)
        logger.info(
            "Observed %s/%s in namespace %s",
            kind,
            name,
            namespace,
        )
        yield resource
    finally:
        # Cleanup
        if created:
            logger.info(
                "Deleting %s/%s in namespace %s",
                kind,
                name,
                namespace,
            )
            try:
                custom.delete_namespaced_custom_object(
                    group,
                    version,
                    namespace,
                    plural,
                    name,
                )
            except ApiException as error:
                # Idempotent deletion, non-error
                if error.status != 404:
                    raise


@contextmanager
def using_bucket(
    custom: client.CustomObjectsApi,
    namespace: str,
    name: str,
    bucket: str,
) -> Iterator[dict[str, Any]]:
    """Create a Garage bucket resource for the context and delete it on exit."""
    with _using_custom_object(
        custom=custom,
        namespace=namespace,
        name=name,
        group=_CRD_GROUP,
        version=_CRD_VERSION,
        kind=_CRD_KIND_BUCKET,
        plural=_CRD_KIND_PLURAL_BUCKET,
        spec={"bucket": bucket, "deletionPolicy": "Delete"},
    ) as resource:
        yield resource


@contextmanager
def using_client_key(
    custom: client.CustomObjectsApi,
    namespace: str,
    name: str,
    target_secret_name: str,
    target_access_key_id: str = "accessKeyId",
    target_secret_access_key: str = "secretAccessKey",
) -> Iterator[dict[str, Any]]:
    """Create a Garage client-key resource for the context and delete it on exit."""
    with _using_custom_object(
        custom=custom,
        namespace=namespace,
        name=name,
        group=_CRD_GROUP,
        version=_CRD_VERSION,
        kind=_CRD_KIND_CLIENT_KEY,
        plural=_CRD_KIND_PLURAL_CLIENT_KEY,
        spec={
            "targetSecret": {
                "name": target_secret_name,
                "targetAccessKeyId": target_access_key_id,
                "targetSecretAccessKey": target_secret_access_key,
            }
        },
    ) as resource:
        yield resource


@contextmanager
def using_client_key_secret(
    custom: client.CustomObjectsApi,
    core: client.CoreV1Api,
    namespace: str,
    name: str,
    target_secret_name: str | None = None,
    target_access_key_id: str = "accessKeyId",
    target_secret_access_key: str = "secretAccessKey",
) -> Iterator[ClientKeySecret]:
    """Create a client key, wait for its Secret, and yield its credentials."""
    # Derive secret name from object name if not given
    if target_secret_name is None:
        target_secret_name = f"{name}-secret"

    # Create client key object in k8s
    with using_client_key(
        custom=custom,
        namespace=namespace,
        name=name,
        target_secret_name=target_secret_name,
        target_access_key_id=target_access_key_id,
        target_secret_access_key=target_secret_access_key,
    ) as client_key_object:
        # Wait for reconciliation to produce a secret object
        secret_object = _wait_secret(core, namespace, target_secret_name)
        # Return the resolved key and token
        yield ClientKeySecret(
            client_key_object=client_key_object,
            secret_object=secret_object,
            client_key_id=_secret_get_data(secret_object, target_access_key_id),
            client_key_token=_secret_get_data(secret_object, target_secret_access_key),
        )


@contextmanager
def using_permissions(
    custom: client.CustomObjectsApi,
    namespace: str,
    name: str,
    bucket: str,
    client_key: str,
    permissions: list[str],
) -> Iterator[dict[str, Any]]:
    """Create a client-key binding for the context and delete it on exit."""
    with _using_custom_object(
        custom=custom,
        namespace=namespace,
        name=name,
        group=_CRD_GROUP,
        version=_CRD_VERSION,
        kind=_CRD_KIND_KEY_BINDING,
        plural=_CRD_KIND_PLURAL_KEY_BINDING,
        spec={
            "bucket": bucket,
            "clientKey": client_key,
            "permissions": permissions,
        },
    ) as resource:
        yield resource


@contextmanager
def using_namespace(core: client.CoreV1Api, namespace_name: str) -> Iterator[None]:
    """Create a namespace for the context and delete it on exit."""
    # Create the requested namespace
    core.create_namespace(client.V1Namespace(metadata=client.V1ObjectMeta(name=namespace_name)))

    try:
        # Probe to check namespace is created
        def is_active():
            namespace = core.read_namespace(namespace_name)
            return namespace if namespace.status.phase == "Active" else None

        # Poll until namespace is ready
        _wait_for(is_active)

        # Run inner block
        yield
    finally:
        # Cleanup deleted namespace
        try:
            core.delete_namespace(namespace_name)
        except ApiException as error:
            # Idempotent
            if error.status != 404:
                raise


def test_write_key_can_write_for_read_key(kubernetes_apis: KubernetesApis):
    """Verify one client key can write an object another key can read."""
    namespace = f"garage-e2e-{_make_id()}"
    bucket = f"e2e-{_make_id()}"
    object_key = "shared-object.txt"
    payload = b"Written by one key and read by another"
    core = kubernetes_apis.core
    custom = kubernetes_apis.custom

    # Unique namespace for the test
    with using_namespace(core=core, namespace_name=namespace):
        # Create bucket for the test
        with using_bucket(
            custom=custom,
            namespace=namespace,
            name="test-bucket",
            bucket=bucket,
        ):
            # Create a key with write permission
            with using_client_key_secret(
                custom=custom,
                core=core,
                namespace=namespace,
                name="write-key",
            ) as write_key:
                with using_permissions(
                    custom=custom,
                    namespace=namespace,
                    name="write-key-permissions",
                    bucket=bucket,
                    client_key=write_key.client_key_object["metadata"]["name"],
                    permissions=["write"],
                ):
                    # Use the generated key to create S3 client
                    write_client = make_s3_client(
                        write_key.client_key_id,
                        write_key.client_key_token,
                    )
                    # Write an object to S3
                    put_object_wait(
                        s3_client=write_client,
                        bucket=bucket,
                        key=object_key,
                        body=payload,
                    )

            # Create a key with read permission
            with using_client_key_secret(
                custom=custom,
                core=core,
                namespace=namespace,
                name="read-key",
            ) as read_key:
                with using_permissions(
                    custom=custom,
                    namespace=namespace,
                    name="read-key-permissions",
                    bucket=bucket,
                    client_key=read_key.client_key_object["metadata"]["name"],
                    permissions=["read"],
                ):
                    # Use generated key to create S3 client
                    read_client = make_s3_client(
                        read_key.client_key_id,
                        read_key.client_key_token,
                    )

                    # Use the read key to read the object from S3
                    response = get_object_wait(
                        s3_client=read_client,
                        bucket=bucket,
                        key=object_key,
                    )
                    # Check round-trip contents
                    assert response == payload
