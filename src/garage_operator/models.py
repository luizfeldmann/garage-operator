"""Models for the Garage CRDs."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class TargetSecret(BaseModel):
    """Reference secret to create."""

    model_config = ConfigDict(populate_by_name=True)

    name: str
    ref_key_id: str = Field(alias="targetAccessKeyId")
    ref_key_secret: str = Field(alias="targetSecretAccessKey")


Permission = Literal["read", "write", "owner"]
"""Type of permissions granted to a client key"""


class GarageClientKeyBindingSpec(BaseModel):
    """Spec of an association between client key and bucket permissions."""

    model_config = ConfigDict(populate_by_name=True)

    bucket: str
    client_key: str = Field(alias="clientKey")
    permissions: set[Permission] = Field(min_length=1)


class GarageClientKeyStatus(BaseModel):
    """Spec of the status/state of the client key."""

    model_config = ConfigDict(populate_by_name=True)

    access_key_id: str | None = Field(default=None, alias="accessKeyId")


class GarageClientKeySpec(BaseModel):
    """Spec of a Garage Client Key CRD."""

    model_config = ConfigDict(populate_by_name=True)

    target_secret: TargetSecret = Field(alias="targetSecret")


DeletionPolicy = Literal["Retain", "Delete"]
"""Policy on how to handle the deletion of the bucket CRD"""


class GarageBucketKeySpec(BaseModel):
    """Spec of a Garage Bucket CRD."""

    model_config = ConfigDict(populate_by_name=True)

    bucket: str
    deletion_policy: DeletionPolicy = Field(alias="deletionPolicy")
