import kopf
from pydantic import ValidationError

from .garage_operator import UsightGarageOperator
from .models import GarageBucketKeySpec, GarageClientKeySpec
from .operator import GarageOperator

_CRD_GROUP = "automation.internal"
_CRD_VERSION = "v1alpha1"
_CRD_BUCKET_KIND_PLURAL = "garagebuckets"
_CRD_CLIENT_KEY_KIND_PLURAL = "garageclientkeys"


def parse_bucket(spec) -> GarageBucketKeySpec:
    """Parses the Bucket CRD from kopf into the model"""
    try:
        return GarageBucketKeySpec.model_validate(dict(spec))
    except ValidationError as e:
        raise kopf.PermanentError(str(e))


def parse_client_key(spec) -> GarageClientKeySpec:
    """Parses the Client Key CRD from kopf into the model"""
    try:
        return GarageClientKeySpec.model_validate(dict(spec))
    except ValidationError as e:
        raise kopf.PermanentError(str(e))


# Startup of operator
# -------------------------------------
@kopf.on.startup()
def startup(memo: kopf.Memo, settings: kopf.OperatorSettings, **kwargs):
    """Service startup"""
    # We handle deletion
    settings.persistence.finalizer = "influxdb-operator.automation.internal/finalizer"

    # Create the operator
    memo.operator = GarageOperator()


# Bucket hooks
# -------------------------------------
@kopf.on.create(_CRD_GROUP, _CRD_VERSION, _CRD_BUCKET_KIND_PLURAL)
@kopf.on.update(_CRD_GROUP, _CRD_VERSION, _CRD_BUCKET_KIND_PLURAL)
@kopf.on.resume(_CRD_GROUP, _CRD_VERSION, _CRD_BUCKET_KIND_PLURAL)
def reconcile_bucket(memo: kopf.Memo, namespace, name, body, spec, **kwargs):
    memo.operator.reconcile_bucket(
        namespace=namespace, name=name, body=body, spec=parse_bucket(spec)
    )


@kopf.on.delete(_CRD_GROUP, _CRD_VERSION, _CRD_BUCKET_KIND_PLURAL)
def delete_bucket(memo: kopf.Memo, namespace, name, spec, **kwargs):
    memo.operator.delete_bucket(namespace=namespace, name=name, spec=parse_bucket(spec))


# Client key hooks
# -------------------------------------
@kopf.on.create(_CRD_GROUP, _CRD_VERSION, _CRD_CLIENT_KEY_KIND_PLURAL)
@kopf.on.update(_CRD_GROUP, _CRD_VERSION, _CRD_CLIENT_KEY_KIND_PLURAL)
@kopf.on.resume(_CRD_GROUP, _CRD_VERSION, _CRD_CLIENT_KEY_KIND_PLURAL)
def reconcile_client_key(memo: kopf.Memo, namespace, name, uid, body, spec, **kwargs):
    memo.operator.reconcile_client_key(
        namespace=namespace, name=name, uid=uid, body=body, spec=parse_client_key(spec)
    )


@kopf.on.delete(_CRD_GROUP, _CRD_VERSION, _CRD_CLIENT_KEY_KIND_PLURAL)
def delete_client_key(memo: kopf.Memo, namespace, name, uid, spec, **kwargs):
    memo.operator.delete_client_key(
        namespace=namespace, name=name, uid=uid, spec=parse_client_key(spec)
    )
