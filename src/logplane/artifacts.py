"""Local immutable content-addressed storage for large or sensitive artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path
from typing import Any, Iterator, Mapping

from logplane.limits import MAX_ARTIFACT_BYTES

_REF_FIELDS = frozenset({"sha256", "size_bytes", "media_type", "kind"})
_REF_SLOTS = frozenset({"artifact", "artifacts", "artifact_ref", "artifact_refs"})


class ArtifactError(ValueError):
    """Base class for invalid or unreadable artifact data."""


class ArtifactIntegrityError(ArtifactError):
    """Stored bytes no longer match their immutable reference."""


def _valid_digest(value: object) -> bool:
    return (isinstance(value, str) and len(value) == 64
            and all(c in "0123456789abcdef" for c in value))


def validate_artifact_ref(value: object) -> dict[str, object]:
    if not isinstance(value, Mapping) or set(value) != _REF_FIELDS:
        raise ArtifactError("artifact reference has an invalid shape")
    if not _valid_digest(value.get("sha256")):
        raise ArtifactError("artifact sha256 must be a lowercase SHA-256 digest")
    size_bytes = value.get("size_bytes")
    if (
        not isinstance(size_bytes, int)
        or isinstance(size_bytes, bool)
        or size_bytes < 0
        or size_bytes > MAX_ARTIFACT_BYTES
    ):
        raise ArtifactError(
            f"artifact size_bytes must be between 0 and {MAX_ARTIFACT_BYTES}"
        )
    for field in ("media_type", "kind"):
        item = value.get(field)
        if (
            not isinstance(item, str)
            or not item.strip()
            or item != item.strip()
            or len(item) > 128
        ):
            raise ArtifactError(f"artifact {field} must be a non-empty string")
    return dict(value)


def _file_checksum(item: dict) -> bool:
    # A file observation is evidence about a file, not a request to open it.
    # A complete reference (including one of kind "file") always takes priority.
    if "media_type" in item or item.get("kind", "file") != "file" or not _valid_digest(item["sha256"]):
        return False
    if "size_bytes" in item and (type(item["size_bytes"]) is not int or item["size_bytes"] < 0):
        return False
    if item.get("kind") == "file" and "size_bytes" in item:
        return True
    return any(isinstance(item.get(key), str) and item[key].strip()
               for key in ("file", "filename", "path"))


def collect_artifact_refs(
    payload: dict, refs: dict[str, dict[str, object]], *, telemetry: bool = False
) -> None:
    """Collect from decoded JSON, validating every occurrence before deduplication."""
    if telemetry:
        # Old bundles can have extra wrapper fields. Require every declared
        # entry to contain a complete reference, even if its digest is missing.
        entries = payload.get("artifacts", [])
        if not isinstance(entries, list) or any(
            not isinstance(ref, dict) or not _REF_FIELDS.issubset(ref) for ref in entries
        ):
            raise ArtifactError("telemetry artifacts must be an array of complete references")
    for ref in iter_artifact_refs(payload):
        digest = str(ref["sha256"])
        previous = refs.get(digest)
        if previous is not None and previous["size_bytes"] != ref["size_bytes"]:
            raise ArtifactError("conflicting sizes for one artifact digest")
        refs[digest] = ref


def iter_artifact_refs(
    payload: dict, *, skip_malformed: bool = False,
) -> Iterator[dict[str, object]]:
    """Visit every reference. Only index backfill may skip malformed legacy
    metadata; valid siblings and children must still be indexed.
    """
    pending: list[tuple[object, bool]] = [(payload, False)]
    while pending:
        item, declared = pending.pop()
        if isinstance(item, list):
            pending.extend((child, declared) for child in item if isinstance(child, (dict, list)))
        elif isinstance(item, dict):
            if _REF_FIELDS.issubset(item):
                try:
                    ref = validate_artifact_ref({key: item[key] for key in _REF_FIELDS})
                except ArtifactError:
                    if not skip_malformed:
                        raise
                else:
                    yield ref
            elif not skip_malformed and declared and {"size_bytes", "media_type", "kind"}.issubset(item):
                raise ArtifactError("artifact reference is missing sha256")
            elif not skip_malformed and "sha256" in item and (declared or not _file_checksum(item)):
                missing = ", ".join(sorted(_REF_FIELDS.difference(item)))
                raise ArtifactError(
                    f"ambiguous sha256 object: missing {missing}; supply a complete artifact "
                    "reference or use file_sha256 for a plain checksum"
                )
            # A metadata object can itself contain a separate, real reference.
            pending.extend((child, key in _REF_SLOTS) for key, child in item.items()
                           if isinstance(child, (dict, list)))


class ArtifactStore:
    """Store bytes by SHA-256 using atomic, same-directory replacement.

    The store never deletes content automatically. A digest may be referenced
    by many immutable events, so retention must only remove blobs proven to be
    unreferenced by the event log.
    """

    def __init__(self, root: str | Path, *, max_bytes: int = MAX_ARTIFACT_BYTES):
        if (
            not isinstance(max_bytes, int)
            or isinstance(max_bytes, bool)
            or max_bytes < 1
            or max_bytes > MAX_ARTIFACT_BYTES
        ):
            raise ValueError(
                f"max_bytes must be between 1 and {MAX_ARTIFACT_BYTES}"
            )
        self.root = Path(root).expanduser().resolve()
        self.max_bytes = max_bytes
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)

    def put_bytes(
        self,
        content: bytes,
        *,
        media_type: str,
        kind: str,
    ) -> dict[str, object]:
        if not isinstance(content, bytes):
            raise TypeError("artifact content must be bytes")
        if len(content) > self.max_bytes:
            raise ArtifactError(
                f"artifact exceeds the configured {self.max_bytes}-byte limit"
            )
        reference = validate_artifact_ref(
            {
                "sha256": hashlib.sha256(content).hexdigest(),
                "size_bytes": len(content),
                "media_type": media_type,
                "kind": kind,
            }
        )
        path = self.path_for(reference)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if path.exists():
            self._verify_path(path, reference)
            return reference

        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{reference['sha256']}.",
            dir=path.parent,
        )
        try:
            os.fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, "wb") as temporary:
                temporary.write(content)
                temporary.flush()
                os.fsync(temporary.fileno())
            os.replace(temporary_name, path)
        finally:
            try:
                os.unlink(temporary_name)
            except FileNotFoundError:
                pass
        self._verify_path(path, reference)
        return reference

    def put_text(
        self,
        content: str,
        *,
        media_type: str = "text/plain; charset=utf-8",
        kind: str,
    ) -> dict[str, object]:
        if not isinstance(content, str):
            raise TypeError("artifact content must be a string")
        return self.put_bytes(
            content.encode("utf-8"),
            media_type=media_type,
            kind=kind,
        )

    def put_json(self, content: Any, *, kind: str) -> dict[str, object]:
        try:
            encoded = json.dumps(
                content,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ArtifactError("artifact must contain JSON-compatible values") from exc
        return self.put_bytes(
            encoded,
            media_type="application/json",
            kind=kind,
        )

    def get_bytes(self, reference: Mapping[str, object]) -> bytes:
        normalized = validate_artifact_ref(reference)
        path = self.path_for(normalized)
        self._verify_path(path, normalized)
        return path.read_bytes()

    def path_for(self, reference: Mapping[str, object]) -> Path:
        normalized = validate_artifact_ref(reference)
        digest = str(normalized["sha256"])
        path = self.root / "sha256" / digest[:2] / digest
        if (self.root / "sha256").is_symlink() or path.parent.is_symlink() or path.is_symlink():
            raise ArtifactIntegrityError("artifact path must not contain a symlink")
        return path

    @staticmethod
    def _verify_path(path: Path, reference: Mapping[str, object]) -> None:
        try:
            information = path.stat()
        except FileNotFoundError as exc:
            raise ArtifactIntegrityError("referenced artifact is missing") from exc
        if not stat.S_ISREG(information.st_mode):
            raise ArtifactIntegrityError("artifact must be a regular file")
        if information.st_size != reference["size_bytes"]:
            raise ArtifactIntegrityError("artifact size does not match its reference")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != reference["sha256"]:
            raise ArtifactIntegrityError("artifact digest does not match its reference")
