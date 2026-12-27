import asyncio
from builtins import anext
from unittest.mock import call

import pytest
from botocore.exceptions import (
    ClientError,
    FlexibleChecksumError,
    IncompleteReadError,
    NoCredentialsError,
)

from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.exception import (
    S3AccessDeniedException,
    S3ConfigurationException,
    S3Exception,
    S3InvalidResponseException,
    S3ObjectNotFoundException,
    S3ObjectTooLargeException,
    S3UnavailableException,
)
from tests.factories.archive import s3_body, s3_client


async def test_exact_limit_with_unknown_size() -> None:
    body = s3_body(b"12345")
    client = s3_client(body)
    adapter = S3ObjectStorageAdapter(_client=client)

    async with adapter.open_object(
        "data", "heads", max_bytes=5, chunk_size=4
    ) as source:
        assert source.size_bytes is None
        assert [chunk async for chunk in source.chunks] == [b"1234", b"5"]

    client.get_object.assert_awaited_once_with(Bucket="data", Key="heads")
    assert body.read.await_args_list == [call(4), call(2), call(1)]
    body.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    ("metadata", "expected", "reads"),
    [
        ({"ContentLength": 9}, S3ObjectTooLargeException, 0),
        ({"ContentLength": -1}, S3InvalidResponseException, 0),
        ({"VersionId": "unexpected"}, S3InvalidResponseException, 0),
        ({"ContentLength": 5}, S3InvalidResponseException, 2),
        ({}, S3ObjectTooLargeException, 1),
    ],
)
async def test_s3_size_and_version_checks(
    metadata: dict[str, object],
    expected: type[S3Exception],
    reads: int,
) -> None:
    body = s3_body(b"data" if metadata else b"longer than expected")
    client = s3_client()
    client.get_object.side_effect = [{"Body": body, "VersionId": "v1"} | metadata]
    adapter = S3ObjectStorageAdapter(_client=client)

    with pytest.raises(expected):
        async with adapter.open_object(
            "data", "heads", "v1", max_bytes=5, chunk_size=8
        ) as source:
            _ = [chunk async for chunk in source.chunks]

    assert body.read.await_count == reads
    body.aclose.assert_awaited_once()


def test_unbounded_reads_are_rejected_before_get() -> None:
    client = s3_client()
    adapter = S3ObjectStorageAdapter(_client=client)

    with pytest.raises(S3ConfigurationException):
        adapter.open_object("data", "heads", max_bytes=8, chunk_size=-1)

    client.get_object.assert_not_called()


async def test_missing_response_body() -> None:
    client = s3_client()
    client.get_object.side_effect = [{}]
    adapter = S3ObjectStorageAdapter(_client=client)

    with pytest.raises(S3InvalidResponseException):
        async with adapter.open_object("data", "heads", max_bytes=8, chunk_size=4):
            pytest.fail("A missing response body must abort the read")


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            IncompleteReadError(actual_bytes=3, expected_bytes=5),
            S3InvalidResponseException,
        ),
        (FlexibleChecksumError(error_msg="checksum"), S3InvalidResponseException),
        (ConnectionResetError(), S3UnavailableException),
        (TimeoutError(), S3UnavailableException),
    ],
)
async def test_stream_error_survives_close(
    error: Exception,
    expected: type[S3Exception],
) -> None:
    body = s3_body(b"")
    body.read.side_effect = [b"a", error]
    adapter = S3ObjectStorageAdapter(_client=s3_client(body))

    with pytest.raises(expected):
        async with adapter.open_object(
            "data", "heads", max_bytes=5, chunk_size=1
        ) as source:
            assert await anext(source.chunks) == b"a"
            await anext(source.chunks)

    body.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject"),
            S3ObjectNotFoundException,
        ),
        (
            ClientError({"Error": {"Code": "NoSuchVersion"}}, "GetObject"),
            S3ObjectNotFoundException,
        ),
        (
            ClientError({"ResponseMetadata": {"HTTPStatusCode": 403}}, "GetObject"),
            S3AccessDeniedException,
        ),
        (
            ClientError({"Error": {"Code": "ExpiredToken"}}, "GetObject"),
            S3AccessDeniedException,
        ),
        (NoCredentialsError(), S3AccessDeniedException),
        (
            ClientError({"Error": {"Code": "SlowDown"}}, "GetObject"),
            S3UnavailableException,
        ),
        (TimeoutError(), S3UnavailableException),
    ],
)
async def test_failed_get(error: Exception, expected: type[S3Exception]) -> None:
    client = s3_client()
    client.get_object.side_effect = error
    adapter = S3ObjectStorageAdapter(_client=client)

    with pytest.raises(expected):
        async with adapter.open_object("data", "heads", max_bytes=5, chunk_size=4):
            pytest.fail("A failed GET must not open the stream")


async def test_cancellation_releases_body() -> None:
    started = asyncio.Event()
    body = s3_body(b"")

    async def read(amount: int) -> bytes:
        started.set()
        await asyncio.Event().wait()
        return b""

    body.read.side_effect = read
    adapter = S3ObjectStorageAdapter(_client=s3_client(body))

    async def consume() -> None:
        async with adapter.open_object(
            "data", "heads", max_bytes=5, chunk_size=4
        ) as source:
            await anext(source.chunks)

    task = asyncio.create_task(consume())
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    body.aclose.assert_awaited_once()


async def test_consumer_error_is_not_an_s3_failure() -> None:
    body = s3_body(b"hello")
    adapter = S3ObjectStorageAdapter(_client=s3_client(body))

    with pytest.raises(OSError, match="destination"):
        async with adapter.open_object(
            "data", "heads", max_bytes=5, chunk_size=4
        ) as source:
            assert await anext(source.chunks) == b"hell"
            raise OSError("destination")

    body.aclose.assert_awaited_once()
