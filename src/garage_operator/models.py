"""Models for the Garage CRDs"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class TargetSecret(BaseModel):
    """Reference secret to create"""

    model_config = ConfigDict(populate_by_name=True)

    name: str
    ref_key_id: str = Field(alias="targetAccessKeyId")
    ref_key_secret: str = Field(alias="targetSecretAccessKey")


Permission = Literal["read", "write", "owner"]
"""Type of permissions granted to a client key"""


class GarageClientKeySpec(BaseModel):
    """Spec of a Garage Client Key CRD"""

    model_config = ConfigDict(populate_by_name=True)

    bucket: str
    target_secret: TargetSecret = Field(alias="targetSecret")
    permissions: set[Permission] = Field(min_length=1)


DeletionPolicy = Literal["Retain", "Delete"]
"""Policy on how to handle the deletion of the bucket CRD"""


class GarageBucketKeySpec(BaseModel):
    """Spec of a Garage Bucket CRD"""

    model_config = ConfigDict(populate_by_name=True)

    bucket: str
    deletion_policy: DeletionPolicy = Field(alias="deletionPolicy")
