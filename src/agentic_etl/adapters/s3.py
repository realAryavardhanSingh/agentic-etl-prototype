"""Writes a batch of released rows to Amazon S3.

Tested with a stand-in for the client only. It has not been run against AWS. The client is
passed in, for example `boto3.client("s3")` from the optional extra `aws`.
"""

import hashlib
import json
from collections.abc import Sequence
from typing import Any, Protocol


class S3Client(Protocol):
    def put_object(self, **request: Any) -> Any: ...


def write_batch(rows: Sequence[dict[str, Any]], bucket: str, prefix: str, client: S3Client) -> str:
    """Store the rows as JSON lines and return the key. The key comes from the content, so
    writing the same batch twice leaves one object."""
    if not rows:
        raise ValueError("there are no rows to write")
    body = "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows).encode()
    folder = f"{prefix.strip('/')}/" if prefix.strip("/") else ""
    key = f"{folder}{hashlib.sha256(body).hexdigest()[:32]}.jsonl"
    client.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/x-ndjson")
    return key
