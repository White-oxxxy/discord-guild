from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass

from types_aiobotocore_s3.client import S3Client
from types_aiobotocore_s3.type_defs import GetObjectRequestTypeDef

from src.infra.adapters.s3.exception import S3ConfigurationException
from src.infra.adapters.s3.stream import S3Object, S3ObjectStream


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class S3ObjectStorageAdapter:
    _client: S3Client

    def open_object(
        self,
        bucket: str,
        key: str,
        version_id: str | None = None,
        *,
        max_bytes: int,
        chunk_size: int,
    ) -> AbstractAsyncContextManager[S3Object]:
        if max_bytes <= 0 or chunk_size <= 0:
            raise S3ConfigurationException()

        request: GetObjectRequestTypeDef = {"Bucket": bucket, "Key": key}

        if version_id is not None:
            request["VersionId"] = version_id

        return S3ObjectStream(
            _client=self._client,
            _request=request,
            _max_bytes=max_bytes,
            _chunk_size=chunk_size,
        )
