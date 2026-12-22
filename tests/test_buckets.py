"""Bucket reconciliation tests."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from garage_operator.garage_operator import GarageOperator
from garage_operator.models import GarageBucketKeySpec


@pytest.fixture
def operator():
    """Create an operator with a mocked Garage bucket API."""
    instance = GarageOperator.__new__(GarageOperator)
    instance.api_buckets = Mock()
    return instance


class TestBuckets:
    """Bucket tests."""

    def test_bucket_creation_not_exists(self, operator):
        """Check a bucket is created when it doesn't already exists."""
        # Finding the bucket in the server returns None
        operator.api_buckets.get_bucket_info.return_value = None

        # Inject k8s reconciliation event
        operator.reconcile_bucket(
            namespace="my-namespace",
            name="my-bucket",
            spec=GarageBucketKeySpec(bucket="my-bucket", deletionPolicy="Delete"),
        )

        # Operator queries the server for the bucket info
        operator.api_buckets.get_bucket_info.assert_called_once_with(global_alias="my-bucket")

        # Server bucket creation is called with the name of the bucket
        operator.api_buckets.create_bucket.assert_called_once()
        request = operator.api_buckets.create_bucket.call_args.args[0]
        assert request.global_alias == "my-bucket"

    def test_bucket_creation_already_exists(self, operator):
        """Check creation of an already existing bucket is idempotent."""
        # Finding the bucket in the server returns an existing bucket
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(id="bucket-id")

        # Inject k8s reconciliation event
        operator.reconcile_bucket(
            namespace="my-namespace",
            name="my-bucket",
            spec=GarageBucketKeySpec(bucket="my-bucket", deletionPolicy="Delete"),
        )

        # Bucket creation API is not invoked again
        operator.api_buckets.create_bucket.assert_not_called()

    def test_bucket_deletion_exists(self, operator):
        """Checks deletion of an existing bucket."""
        # Finds existing bucket in the server
        operator.api_buckets.get_bucket_info.return_value = SimpleNamespace(id="bucket-id")

        # Inject k8s deletion event
        operator.delete_bucket(
            namespace="my-namespace",
            name="my-bucket",
            spec=GarageBucketKeySpec(bucket="my-bucket", deletionPolicy="Delete"),
        )

        # Checks bucket exists and gets the internal ID
        operator.api_buckets.get_bucket_info.assert_called_once_with(global_alias="my-bucket")

        # Invokes deletion using the returned ID
        operator.api_buckets.delete_bucket.assert_called_once_with(id="bucket-id")

    def test_bucket_deletion_not_exists(self, operator):
        """Checks deletion of a bucket which doesn't exist is idempotent."""
        # Bucket is not found in the server
        operator.api_buckets.get_bucket_info.return_value = None

        # Inject k8s deletion event
        operator.delete_bucket(
            namespace="my-namespace",
            name="my-bucket",
            spec=GarageBucketKeySpec(bucket="my-bucket", deletionPolicy="Delete"),
        )

        # Deletion API never called
        operator.api_buckets.delete_bucket.assert_not_called()

    def test_bucket_deletion_retained(self, operator):
        """Do not delete a bucket whose policy is Retain."""
        # Inject k8s deletion event
        # The bucket being deleted has a Retain policy
        operator.delete_bucket(
            namespace="my-namespace",
            name="my-bucket",
            spec=GarageBucketKeySpec(bucket="my-bucket", deletionPolicy="Retain"),
        )

        # API is never invoked
        operator.api_buckets.delete_bucket.assert_not_called()
