import re
from urllib.parse import urlsplit

from src.infra.adapters.s3.exception import S3ConfigurationException
from src.infra.adapters.s3.settings import S3Settings


def valid_bucket(name: str) -> bool:
    return ".." not in name and bool(
        re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", name)
    )


class S3ConfigValidator:
    @classmethod
    def validate(cls, settings: S3Settings) -> None:
        if not valid_bucket(settings.bucket) or settings.signature_version != "s3v4":
            raise S3ConfigurationException()

        if settings.region is not None and not settings.region.strip():
            raise S3ConfigurationException()

        if settings.endpoint_url is not None:
            cls._validate_endpoint(settings.endpoint_url)

        for value in (
            settings.connect_timeout_seconds,
            settings.read_timeout_seconds,
            settings.total_max_attempts,
        ):
            if type(value) is not int or value < 1:
                raise S3ConfigurationException()

        credentials = (settings.access_key_id, settings.secret_access_key)
        if (any(credentials) or settings.session_token) and not all(credentials):
            raise S3ConfigurationException()

        for secret in (*credentials, settings.session_token):
            if secret is not None and not secret.strip():
                raise S3ConfigurationException()

    @staticmethod
    def _validate_endpoint(url: str) -> None:
        try:
            endpoint = urlsplit(url)
            port = endpoint.port
        except ValueError:
            raise S3ConfigurationException() from None

        if (
            endpoint.scheme not in ("https", "http")
            or not endpoint.hostname
            or port == 0
            or endpoint.username is not None
            or endpoint.path not in ("", "/")
            or endpoint.query
            or endpoint.fragment
            or any(char.isspace() for char in url)
        ):
            raise S3ConfigurationException()
