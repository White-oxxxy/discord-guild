from io import BytesIO
from unittest.mock import AsyncMock

from aiobotocore.response import StreamingBody
from types_aiobotocore_s3.client import S3Client


def s3_body(content: bytes) -> AsyncMock:
    body = AsyncMock(spec=StreamingBody)
    body.read.side_effect = BytesIO(content).read

    return body


def s3_client(*bodies: AsyncMock) -> AsyncMock:
    client = AsyncMock(spec_set=S3Client)
    client.get_object.side_effect = [{"Body": body} for body in bodies]

    return client
