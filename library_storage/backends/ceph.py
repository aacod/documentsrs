"""Ceph RADOS Gateway (S3-compatible) storage backend.

Ceph exposes object storage through the RADOS Gateway (RGW), which speaks
the S3 API. We therefore talk to Ceph with ``boto3``, pointed at the RGW
endpoint instead of AWS. This is the *destination* of the live migration:
the Library Management System's documents end up in a Ceph bucket, backed
by RADOS and replicated across the cluster per the pool's CRUSH rules.

``boto3`` is imported lazily so the rest of the package -- and the whole
test suite -- works in environments that do not have it installed.
"""

from __future__ import annotations

from collections.abc import Iterator

from library_storage.backends.base import StorageBackend, compute_etag
from library_storage.models import ObjectMeta


class CephRGWBackend(StorageBackend):
    """S3-over-RGW backend for a Ceph cluster.

    Parameters mirror what an operator gets from ``radosgw-admin user info``:
    an endpoint URL, an access/secret key pair, and a target bucket. The
    bucket is created on first use if ``create_bucket`` is true.
    """

    def __init__(
        self,
        *,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        region: str = "default",
        name: str = "ceph",
        create_bucket: bool = True,
        addressing_style: str = "path",
    ) -> None:
        self.name = name
        self.bucket = bucket
        self._endpoint = endpoint_url

        try:
            import boto3
            from botocore.client import Config
        except ImportError as exc:  # pragma: no cover - exercised via message
            raise RuntimeError(
                "CephRGWBackend requires the 'boto3' package. "
                "Install it with: pip install boto3"
            ) from exc

        self._botocore_error = self._resolve_client_error()
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            # RGW is happiest with path-style addressing and SigV4.
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": addressing_style},
            ),
        )
        if create_bucket:
            self._ensure_bucket()

    @staticmethod
    def _resolve_client_error():
        from botocore.exceptions import ClientError

        return ClientError

    def _ensure_bucket(self) -> None:
        try:
            self._client.head_bucket(Bucket=self.bucket)
        except self._botocore_error:
            self._client.create_bucket(Bucket=self.bucket)

    # -- StorageBackend ------------------------------------------------------

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> ObjectMeta:
        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=data,
            ContentType=content_type,
        )
        return ObjectMeta(
            key=key,
            size=len(data),
            etag=compute_etag(data),
            content_type=content_type,
        )

    def get(self, key: str) -> bytes:
        try:
            resp = self._client.get_object(Bucket=self.bucket, Key=key)
        except self._botocore_error as exc:
            if self._is_not_found(exc):
                raise KeyError(f"{self.name}: no such object {key!r}") from None
            raise
        return resp["Body"].read()

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=self.bucket, Key=key)

    def exists(self, key: str) -> bool:
        try:
            self._client.head_object(Bucket=self.bucket, Key=key)
            return True
        except self._botocore_error as exc:
            if self._is_not_found(exc):
                return False
            raise

    def head(self, key: str) -> ObjectMeta:
        try:
            resp = self._client.head_object(Bucket=self.bucket, Key=key)
        except self._botocore_error as exc:
            if self._is_not_found(exc):
                raise KeyError(f"{self.name}: no such object {key!r}") from None
            raise
        # RGW returns the md5 as the ETag for single-part uploads.
        etag = resp.get("ETag", "").strip('"')
        return ObjectMeta(
            key=key,
            size=int(resp.get("ContentLength", 0)),
            etag=etag,
            content_type=resp.get("ContentType", "application/octet-stream"),
        )

    def list(self, prefix: str = "") -> Iterator[ObjectMeta]:
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield ObjectMeta(
                    key=obj["Key"],
                    size=int(obj["Size"]),
                    etag=obj.get("ETag", "").strip('"'),
                )

    @staticmethod
    def _is_not_found(exc) -> bool:
        code = exc.response.get("Error", {}).get("Code", "")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return code in {"404", "NoSuchKey", "NoSuchBucket"} or status == 404
