from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass

from aiohttp import ClientError as HttpClientError
from botocore.exceptions import BotoCoreError, ClientError
from types_aiobotocore_s3.client import S3Client
from types_aiobotocore_s3.type_defs import GetObjectRequestTypeDef

from src.infra.adapters.s3.exception import (
    S3ConfigurationException,
    S3UnavailableException,
)
from src.infra.adapters.s3.stream import S3Object, S3ObjectStream


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class S3ObjectStorageAdapter:
    _client: S3Client

    @property
    def endpoint(self) -> str:
        return self._client.meta.endpoint_url

    async def versioning_enabled(self, bucket: str, owner: str) -> bool:
        try:
            result = await self._client.get_bucket_versioning(
                Bucket=bucket, ExpectedBucketOwner=owner
            )
        except (BotoCoreError, ClientError, HttpClientError, OSError):
            raise S3UnavailableException() from None

        return result.get("Status") == "Enabled"

    async def unused_prefix(self, bucket: str, owner: str, prefix: str) -> bool:
        try:
            page = await self._client.list_object_versions(
                Bucket=bucket, ExpectedBucketOwner=owner, Prefix=prefix, MaxKeys=1
            )
        except (BotoCoreError, ClientError, HttpClientError, OSError):
            raise S3UnavailableException() from None

        return (
            page.get("Name") == bucket
            and page.get("Prefix") == prefix
            and page.get("IsTruncated") is False
            and not page.get("Versions")
            and not page.get("DeleteMarkers")
            and not page.get("CommonPrefixes")
        )

    def open_object(
        self,
        bucket: str,
        key: str,
        version_id: str | None = None,
        *,
        max_bytes: int,
        chunk_size: int,
        owner: str | None = None,
    ) -> AbstractAsyncContextManager[S3Object]:
        if max_bytes <= 0 or chunk_size <= 0:
            raise S3ConfigurationException()

        request: GetObjectRequestTypeDef = {"Bucket": bucket, "Key": key}

        if owner is not None:
            request["ExpectedBucketOwner"] = owner

        if version_id is not None:
            request["VersionId"] = version_id

        return S3ObjectStream(
            _client=self._client,
            _request=request,
            _max_bytes=max_bytes,
            _chunk_size=chunk_size,
        )
