"""D-003a: MaterialStore local and fake/real MinIO contracts."""

from __future__ import annotations

import hashlib
import io
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from service.backends.storage import (
    InvalidObjectKeyError,
    LocalMaterialStore,
    MaterialChecksumError,
    MaterialNotFoundError,
    MaterialTooLargeError,
    MinioMaterialStore,
    validate_object_key,
    validate_prefix,
)

DATA = b"\x89PNG\r\n\x1a\n" + b"material-payload"
DIGEST = hashlib.sha256(DATA).hexdigest()


class FakeNotFound(Exception):
    code = "NoSuchKey"


class FakeResponse:
    def __init__(self, data: bytes) -> None:
        self._buffer = io.BytesIO(data)
        self.closed = False
        self.released = False

    def read(self, amount: int = -1) -> bytes:
        return self._buffer.read(amount)

    def close(self) -> None:
        self.closed = True

    def release_conn(self) -> None:
        self.released = True


class FakeMinioClient:
    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}
        self.content_types: dict[tuple[str, str], str] = {}
        self.made_buckets: list[str] = []
        self.removed: list[str] = []

    def bucket_exists(self, bucket: str) -> bool:
        return bucket in self.buckets

    def make_bucket(self, bucket: str) -> None:
        self.buckets.add(bucket)
        self.made_buckets.append(bucket)

    def put_object(self, bucket, key, data, length, content_type=None):  # noqa: ANN001
        payload = data.read(length)
        assert len(payload) == length
        self.objects[(bucket, key)] = payload
        self.content_types[(bucket, key)] = content_type
        return SimpleNamespace(etag="fake")

    def get_object(self, bucket, key):  # noqa: ANN001
        payload = self.objects.get((bucket, key))
        if payload is None:
            raise FakeNotFound(f"missing {key}")
        return FakeResponse(payload)

    def stat_object(self, bucket, key):  # noqa: ANN001
        payload = self.objects.get((bucket, key))
        if payload is None:
            raise FakeNotFound(f"missing {key}")
        return SimpleNamespace(
            size=len(payload),
            content_type=self.content_types.get((bucket, key)),
        )

    def list_objects(self, bucket, prefix="", recursive=True):  # noqa: ANN001
        del recursive
        for (stored_bucket, stored_key), payload in sorted(self.objects.items()):
            if stored_bucket == bucket and stored_key.startswith(prefix):
                yield SimpleNamespace(object_name=stored_key, size=len(payload))

    def remove_object(self, bucket, key):  # noqa: ANN001
        self.objects.pop((bucket, key), None)
        self.removed.append(key)


@pytest.fixture(params=["local", "fake-minio"])
def store(request: pytest.FixtureRequest, tmp_path: Path):
    if request.param == "local":
        yield LocalMaterialStore(tmp_path / "store")
    else:
        client = FakeMinioClient()
        yield MinioMaterialStore(
            "minio:9000", "ak", "sk", "bucket", client=client
        )


# -- key validation --------------------------------------------------------


@pytest.mark.parametrize(
    "key",
    [
        "",
        "/absolute",
        "../escape",
        "a/../b",
        "a/./b",
        "a//b",
        "a\\b",
        "C:windows",
        "a\x00b",
        "trailing/",
    ],
)
def test_invalid_object_keys_are_rejected(key: str):
    with pytest.raises(InvalidObjectKeyError):
        validate_object_key(key)


def test_prefix_validation_allows_trailing_slash_but_not_traversal():
    assert validate_prefix("intakes/staging/batch-1/") == "intakes/staging/batch-1/"
    for bad in ("", "/", "../", "a/../", "a//", "a\\b/"):
        with pytest.raises(InvalidObjectKeyError):
            validate_prefix(bad)


# -- store contract --------------------------------------------------------


def test_put_get_stream_copy_exists_and_checksum(store, tmp_path: Path):
    source = tmp_path / "source.png"
    source.write_bytes(DATA)

    stored = store.put_bytes("intakes/batch-1/materials/a.png", DATA)
    assert stored.key == "intakes/batch-1/materials/a.png"
    assert stored.sha256 == DIGEST
    assert stored.size == len(DATA)
    assert store.exists("intakes/batch-1/materials/a.png") is True
    assert store.exists("intakes/batch-1/materials/missing.png") is False
    assert store.get_bytes("intakes/batch-1/materials/a.png") == DATA
    assert b"".join(
        store.iter_bytes("intakes/batch-1/materials/a.png", chunk_size=4)
    ) == DATA

    from_file = store.put_file("intakes/batch-1/materials/b.png", source)
    assert from_file.sha256 == DIGEST
    assert from_file.size == len(DATA)
    assert store.get_bytes("intakes/batch-1/materials/b.png") == DATA

    copied = store.copy(
        "intakes/batch-1/materials/a.png", "intakes/batch-1/materials/c.png"
    )
    assert copied.sha256 == DIGEST
    assert store.get_bytes("intakes/batch-1/materials/c.png") == DATA

    destination = tmp_path / "downloaded" / "a.png"
    result = store.download_to(
        "intakes/batch-1/materials/a.png",
        destination,
        expected_sha256=DIGEST,
    )
    assert result == destination
    assert destination.read_bytes() == DATA
    assert list(destination.parent.glob("*.part")) == []
    assert list(destination.parent.glob(".a.png.*")) == []

    with pytest.raises(MaterialChecksumError):
        store.download_to(
            "intakes/batch-1/materials/a.png",
            tmp_path / "bad" / "a.png",
            expected_sha256="0" * 64,
        )
    assert not (tmp_path / "bad" / "a.png").exists()
    assert list((tmp_path / "bad").glob("*.part")) == []

    with pytest.raises(MaterialNotFoundError):
        store.get_bytes("intakes/batch-1/materials/missing.png")


def test_size_limits_and_path_escape_are_enforced(store, tmp_path: Path):
    store.put_bytes("ok/file.png", DATA)
    with pytest.raises(MaterialTooLargeError):
        store.get_bytes("ok/file.png", max_bytes=len(DATA) - 1)
    with pytest.raises(MaterialTooLargeError):
        list(store.iter_bytes("ok/file.png", max_bytes=len(DATA) - 1))
    with pytest.raises(MaterialTooLargeError):
        store.download_to(
            "ok/file.png", tmp_path / "too-large.png", max_bytes=len(DATA) - 1
        )
    assert not (tmp_path / "too-large.png").exists()
    assert store.get_bytes("ok/file.png", max_bytes=len(DATA)) == DATA

    with pytest.raises(InvalidObjectKeyError):
        store.put_bytes("../outside.png", DATA)
    with pytest.raises(InvalidObjectKeyError):
        store.get_bytes("/etc/passwd")
    if isinstance(store, LocalMaterialStore):
        assert not (tmp_path / "outside.png").exists()


def test_delete_prefix_removes_only_matching_objects(store):
    store.put_bytes("intakes/batch-1/materials/a.png", b"a")
    store.put_bytes("intakes/batch-1/tasks.jsonl", b"{}\n")
    store.put_bytes("intakes/batch-10/materials/a.png", b"other")
    store.put_bytes("intakes/batch-2/materials/a.png", b"keep")

    removed = store.delete_prefix("intakes/batch-1/")
    assert removed == 2
    assert store.exists("intakes/batch-1/materials/a.png") is False
    assert store.exists("intakes/batch-1/tasks.jsonl") is False
    assert store.exists("intakes/batch-10/materials/a.png") is True
    assert store.exists("intakes/batch-2/materials/a.png") is True
    assert store.delete_prefix("intakes/batch-1/") == 0

    with pytest.raises(InvalidObjectKeyError):
        store.delete_prefix("../escape/")


def test_minio_auto_creates_bucket_lazily(tmp_path: Path):
    client = FakeMinioClient()
    store = MinioMaterialStore("minio:9000", "ak", "sk", "auto-bucket", client=client)
    assert client.made_buckets == []
    store.put_bytes("k/file.png", DATA)
    assert "auto-bucket" in client.buckets
    assert client.made_buckets == ["auto-bucket"]
    store.put_bytes("k/file2.png", b"x")
    assert client.made_buckets == ["auto-bucket"]


def test_minio_from_settings_reads_secrets_without_scheme(tmp_path: Path):
    from service.config import Settings, REPO_ROOT

    settings = Settings(
        _env_file=None,
        audit_data_dir=tmp_path / "data",
        audit_artifacts_dir=REPO_ROOT / "local-runs" / "standalone-engine",
        audit_minio_endpoint="minio:9000",
        audit_minio_access_key="test-ak",
        audit_minio_secret_key="test-sk",
        audit_minio_bucket="materials-test",
        audit_minio_secure=True,
    )
    store = MinioMaterialStore.from_settings(settings)
    assert store.endpoint == "minio:9000"
    assert store.bucket == "materials-test"
    assert store.secure is True
    with pytest.raises(ValueError):
        MinioMaterialStore("http://minio:9000", "ak", "sk", "bucket")


def test_minio_missing_driver_fails_clearly(
    monkeypatch: pytest.MonkeyPatch,
):
    from service.backends.storage import MaterialStoreConnectionError

    monkeypatch.setitem(sys.modules, "minio", None)
    store = MinioMaterialStore("minio:9000", "ak", "sk", "bucket")
    with pytest.raises(MaterialStoreConnectionError):
        store.exists("k/file.png")


def test_download_temp_file_crawl_cleanup(store, tmp_path: Path):
    store.put_bytes("k/file.png", DATA)
    destination = tmp_path / "dl" / "file.png"
    store.download_to("k/file.png", destination, expected_sha256=DIGEST)
    assert destination.read_bytes() == DATA
    assert [path.name for path in destination.parent.iterdir()] == ["file.png"]


# -- endpoint, bucket race, streaming copy and snapshot uploads ------------


def test_minio_endpoint_validation_is_strict():
    for bad in (
        "http://minio:9000",
        "bad host:9000",
        "[bad]:9000",
        "[::1:9000",
        "minio:9000 ",
        "minio_:9000",
        "999.999.999.999:9000",
        "::1:9000",
    ):
        with pytest.raises(ValueError):
            MinioMaterialStore(bad, "ak", "sk", "bucket")
    for good in ("minio:9000", "127.0.0.1:9000", "[::1]:9000", "[2001:db8::1]:9000"):
        assert MinioMaterialStore(good, "ak", "sk", "bucket").endpoint == good


def test_minio_bucket_owned_race_and_recheck():
    class OwnedError(Exception):
        code = "BucketAlreadyOwnedByYou"

    class BucketRaceClient(FakeMinioClient):
        def make_bucket(self, bucket: str) -> None:
            self.buckets.add(bucket)
            raise OwnedError("created by peer")

    client = BucketRaceClient()
    store = MinioMaterialStore("minio:9000", "ak", "sk", "race", client=client)
    stored = store.put_bytes("k/file.png", DATA)
    assert stored.size == len(DATA)
    assert client.objects[("race", "k/file.png")] == DATA

    class LyingOwnedClient(FakeMinioClient):
        def bucket_exists(self, bucket: str) -> bool:
            return False

        def make_bucket(self, bucket: str) -> None:
            raise OwnedError("owned elsewhere")

    with pytest.raises(OwnedError):
        MinioMaterialStore(
            "minio:9000", "ak", "sk", "missing", client=LyingOwnedClient()
        ).put_bytes("k/file.png", DATA)

    class OtherBucketError(Exception):
        code = "BucketAlreadyExists"

    class ForeignBucketClient(FakeMinioClient):
        def make_bucket(self, bucket: str) -> None:
            raise OtherBucketError("owned by another account")

    with pytest.raises(OtherBucketError):
        MinioMaterialStore(
            "minio:9000", "ak", "sk", "foreign", client=ForeignBucketClient()
        ).put_bytes("k/file.png", DATA)


def test_minio_copy_streams_chunks_and_preserves_content_type():
    class ChunkedResponse(FakeResponse):
        def read(self, amount: int = -1) -> bytes:
            if amount is None or amount < 0 or amount > 16:
                raise AssertionError(f"unexpected whole-object read({amount})")
            return super().read(amount)

    class ChunkedClient(FakeMinioClient):
        def get_object(self, bucket, key):  # noqa: ANN001
            payload = self.objects.get((bucket, key))
            if payload is None:
                raise FakeNotFound(f"missing {key}")
            return ChunkedResponse(payload)

        def put_object(self, bucket, key, data, length, content_type=None):  # noqa: ANN001
            chunks: list[bytes] = []
            remaining = length
            while remaining > 0:
                chunk = data.read(min(4, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            payload = b"".join(chunks)
            assert len(payload) == length
            self.objects[(bucket, key)] = payload
            self.content_types[(bucket, key)] = content_type
            return SimpleNamespace(etag="fake")

    client = ChunkedClient()
    store = MinioMaterialStore("minio:9000", "ak", "sk", "bucket", client=client)
    store.put_bytes("src/a.png", DATA, media_type="image/png")
    copied = store.copy("src/a.png", "dst/b.png")
    assert copied.sha256 == DIGEST and copied.size == len(DATA)
    assert client.content_types[("bucket", "dst/b.png")] == "image/png"
    assert client.objects[("bucket", "dst/b.png")] == DATA


def test_minio_put_file_uploads_immutable_snapshot(tmp_path: Path):
    source = tmp_path / "source.png"
    source.write_bytes(DATA)
    mutated = b"\x89PNG\r\n\x1a\n" + b"changed-after-hash"

    class MutatingClient(FakeMinioClient):
        def put_object(self, bucket, key, data, length, content_type=None):  # noqa: ANN001
            source.write_bytes(mutated)
            payload = data.read(length)
            assert len(payload) == length
            self.objects[(bucket, key)] = payload
            self.content_types[(bucket, key)] = content_type
            return SimpleNamespace(etag="fake")

    client = MutatingClient()
    store = MinioMaterialStore("minio:9000", "ak", "sk", "bucket", client=client)
    stored = store.put_file("src/a.png", source, media_type="image/png")
    assert stored.sha256 == DIGEST
    assert client.objects[("bucket", "src/a.png")] == DATA


def test_local_delete_prefix_slash_scopes_traversal_and_empty_dirs(tmp_path: Path):
    store = LocalMaterialStore(tmp_path / "store")
    store.put_bytes("intakes/batch-1/materials/a.png", b"a")
    store.put_bytes("intakes/batch-1/tasks.jsonl", b"{}")
    other_parent = store.root / "intakes" / "batch-2"
    other_nested = other_parent / "materials"
    other_nested.mkdir(parents=True)
    unrelated_empty = store.root / "unrelated-empty"
    unrelated_empty.mkdir(parents=True)

    removed = store.delete_prefix("intakes/batch-1/")
    assert removed == 2
    assert not (store.root / "intakes" / "batch-1").exists()
    # Another batch that is between mkdir and its first upload keeps its dirs.
    assert other_parent.is_dir()
    assert other_nested.is_dir()
    assert unrelated_empty.is_dir()
    # The other batch can still be populated normally after cleanup.
    assert store.put_bytes("intakes/batch-2/materials/b.png", b"b").size == 1
