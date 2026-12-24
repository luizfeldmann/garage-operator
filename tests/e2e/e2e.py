"""Exercise Garage S3 permissions through the operator in kind."""

import base64
import os
import socket
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import boto3
import pytest
from botocore.client import BaseClient
from botocore.config import Config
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

    def get_secret() -> client.V1Secret | None:
        """Read the requested secret fron k8s."""
        try:
            return core.read_namespaced_secret(secret_name, namespace)
        except ApiException as error:
            if error.status == 404:
                return None
            raise

    # Poll until the secret becomes available
    return _wait_for(get_secret)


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
        yield _wait_for(get_object)
    finally:
        # Cleanup
        if created:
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
    target_access_key_id: str,
    target_secret_access_key: str,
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
    target_secret_name: str,
    target_access_key_id: str,
    target_secret_access_key: str,
) -> Iterator[ClientKeySecret]:
    """Create a client key, wait for its Secret, and yield its credentials."""
    with using_client_key(
        custom,
        namespace,
        name,
        target_secret_name,
        target_access_key_id,
        target_secret_access_key,
    ) as client_key_object:
        secret_object = _wait_secret(core, namespace, target_secret_name)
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


def test_foo():
    """Test foo."""
