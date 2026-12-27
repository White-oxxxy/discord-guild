from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from types import TracebackType

from aiobotocore.response import StreamingBody
from aiohttp import ClientError as HttpClientError
from botocore.exceptions import (
    BotoCoreError,
    ChecksumError,
    ClientError,
    FlexibleChecksumError,
    IncompleteReadError,
    NoCredentialsError,
    PartialCredentialsError,
)
from types_aiobotocore_s3.client import S3Client
from types_aiobotocore_s3.type_defs import GetObjectRequestTypeDef

from src.infra.adapters.s3.exception import (
    S3AccessDeniedException,
    S3Exception,
    S3InvalidResponseException,
    S3ObjectNotFoundException,
    S3ObjectTooLargeException,
    S3UnavailableException,
)


def _client_error(error: ClientError) -> S3Exception:
    code = error.response.get("Error", {}).get("Code")
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

    if status in (401, 403) or code in (
        "AccessDenied",
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
        "ExpiredToken",
        "InvalidToken",
    ):
        return S3AccessDeniedException()

    if status == 404 or code in ("NoSuchKey", "NoSuchVersion", "NotFound"):
        return S3ObjectNotFoundException()

    return S3UnavailableException()


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class S3Object:
    etag: str | None
    version_id: str | None
    size_bytes: int | None
    chunks: AsyncIterator[bytes]


@dataclass(
    slots=True,
    kw_only=True,
)
class S3ObjectStream:
    _client: S3Client
    _request: GetObjectRequestTypeDef
    _max_bytes: int
    _chunk_size: int
    _body: StreamingBody | None = field(default=None, init=False)

    async def __aenter__(self) -> S3Object:
        try:
            response = await self._client.get_object(**self._request)

        except ClientError as error:
            raise _client_error(error) from None

        except (NoCredentialsError, PartialCredentialsError):
            raise S3AccessDeniedException() from None

        except (BotoCoreError, HttpClientError, OSError):
            raise S3UnavailableException() from None

        body = response.get("Body")
        if body is None:
            raise S3InvalidResponseException()

        size = response.get("ContentLength")
        version = response.get("VersionId")
        expected = self._request.get("VersionId")

        if (expected is not None and version != expected) or (
            size is not None and size < 0
        ):
            await body.aclose()
            raise S3InvalidResponseException()

        if size is not None and size > self._max_bytes:
            await body.aclose()
            raise S3ObjectTooLargeException()

        self._body = body

        return S3Object(
            etag=response.get("ETag"),
            version_id=version,
            size_bytes=size,
            chunks=self._chunks(body, size),
        )

    async def _chunks(
        self,
        body: StreamingBody,
        size: int | None,
    ) -> AsyncIterator[bytes]:
        total = 0

        try:
            while True:
                amount = min(self._chunk_size, self._max_bytes - total + 1)
                chunk = await body.read(amount)
                if not chunk:
                    break

                total += len(chunk)
                if total > self._max_bytes:
                    raise S3ObjectTooLargeException()

                yield chunk

        except (IncompleteReadError, ChecksumError, FlexibleChecksumError):
            raise S3InvalidResponseException() from None

        except (BotoCoreError, HttpClientError, OSError):
            raise S3UnavailableException() from None

        if size is not None and total != size:
            raise S3InvalidResponseException()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._body is not None:
            body = self._body
            self._body = None
            await body.aclose()
