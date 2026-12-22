"""App entry-point."""

import kopf
from pydantic import BaseModel, ValidationError

from .constants import (
    _CRD_GROUP,
    _CRD_KIND_PLURAL_BUCKET,
    _CRD_KIND_PLURAL_CLIENT_KEY,
    _CRD_KIND_PLURAL_KEY_BINDING,
    _CRD_VERSION,
)
from .garage_operator import GarageOperator
from .models import (
    GarageBucketKeySpec,
    GarageClientKeyBindingSpec,
    GarageClientKeySpec,
    GarageClientKeyStatus,
)


def parse[T: BaseModel](model: type[T], spec) -> T:
    """Parse a CRD spec from kopf into its model."""
    try:
        return model.model_validate(dict(spec))
    except ValidationError as e:
        raise kopf.PermanentError(str(e)) from e


# Startup of operator
# -------------------------------------
@kopf.on.startup()
def startup(memo: kopf.Memo, settings: kopf.OperatorSettings, **kwargs):
    """Service startup."""
    # We handle deletion
    settings.persistence.finalizer = "influxdb-operator.automation.internal/finalizer"

    # Create the operator
    memo.operator = GarageOperator()


# Bucket hooks
# -------------------------------------
@kopf.on.create(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_BUCKET)
@kopf.on.update(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_BUCKET)
@kopf.on.resume(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_BUCKET)
def reconcile_bucket(memo: kopf.Memo, namespace, name, body, spec, **kwargs):
    """Reconcile and S3 bucket."""
    memo.operator.reconcile_bucket(
        namespace=namespace, name=name, spec=parse(GarageBucketKeySpec, spec)
    )


@kopf.on.delete(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_BUCKET)
def delete_bucket(memo: kopf.Memo, namespace, name, spec, **kwargs):
    """Delete an S3 bucket."""
    memo.operator.delete_bucket(
        namespace=namespace, name=name, spec=parse(GarageBucketKeySpec, spec)
    )


# Client key hooks
# -------------------------------------
@kopf.on.create(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_CLIENT_KEY)
@kopf.on.update(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_CLIENT_KEY)
@kopf.on.resume(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_CLIENT_KEY)
def reconcile_client_key(
    memo: kopf.Memo, namespace, name, uid, body, spec, status, patch, **kwargs
):
    """Reconcile a client-key."""
    memo.operator.reconcile_client_key(
        namespace=namespace,
        name=name,
        uid=uid,
        body=body,
        spec=parse(GarageClientKeySpec, spec),
        status=parse(GarageClientKeyStatus, status),
        patch=patch,
    )


@kopf.on.delete(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_CLIENT_KEY)
def delete_client_key(memo: kopf.Memo, namespace, name, uid, spec, status, **kwargs):
    """Delete a client-key."""
    memo.operator.delete_client_key(
        namespace=namespace,
        name=name,
        uid=uid,
        spec=parse(GarageClientKeySpec, spec),
        status=parse(GarageClientKeyStatus, status),
    )


# Key binding hooks
# -------------------------------------


@kopf.on.create(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_KEY_BINDING)
@kopf.on.update(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_KEY_BINDING)
@kopf.on.resume(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_KEY_BINDING)
@kopf.timer(
    _CRD_GROUP,
    _CRD_VERSION,
    _CRD_KIND_PLURAL_KEY_BINDING,
    interval=300,
    initial_delay=300,
)
def reconcile_binding(memo: kopf.Memo, namespace, name, spec, **kwargs):
    """Reconcile a client-key to permission binding."""
    memo.operator.reconcile_binding(
        namespace=namespace,
        name=name,
        spec=parse(GarageClientKeyBindingSpec, spec),
    )


@kopf.on.delete(_CRD_GROUP, _CRD_VERSION, _CRD_KIND_PLURAL_KEY_BINDING)
def delete_binding(memo: kopf.Memo, namespace, name, spec, **kwargs):
    """Delete a client-key to permission binding."""
    memo.operator.delete_binding(
        namespace=namespace,
        name=name,
        spec=parse(GarageClientKeyBindingSpec, spec),
    )
