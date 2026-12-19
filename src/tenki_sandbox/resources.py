from __future__ import annotations

import tempfile
import time
from dataclasses import replace
from datetime import datetime
from collections.abc import Callable

from ._convert import (
    snapshot,
    snapshot_download_url,
    template,
    template_build,
    template_context_archive,
    volume,
)
from . import template_context as _context
from . import _storage
from . import constants
from ._pb import pb, template_pb
from ._pagination import advance_page_token
from ._resource_validation import validate_template_resources
from ._time import timestamp
from .errors import (
    SnapshotFailedError,
    SnapshotNotDurableError,
    SnapshotNotFoundError,
    SnapshotWaitTimeoutError,
    template_build_failed_error,
    TemplateBuildWaitCancelledError,
    _TemplateBuildWaitTimeout,
    VolumeNotFoundError,
    VolumeSyncPendingError,
    map_rpc_error,
    map_template_spec_error,
)
from .models import (
    Snapshot,
    SnapshotDownloadURL,
    Template,
    TemplateBuild,
    TemplateBuildEvent,
    Volume,
    StorageConnection,
    StorageConnectionCredentials,
    StorageConnectionList,
    StorageConnectionTest,
    StorageDefaults,
    TemplateContextArchive,
)
from .template_context import LocalContext
from .template_spec import TemplateSpec
from .warning import WarningHandler, emit_warnings, template_warnings_from_proto


class Volumes:
    def __init__(self, rpc) -> None:
        self._rpc = rpc

    def create(
        self,
        *,
        workspace_id: str | None = None,
        name: str,
        size_bytes: int,
    ) -> Volume:
        req = pb.CreateVolumeRequest(name=name, size_bytes=size_bytes)
        if workspace_id and workspace_id.strip():
            req.workspace_id = workspace_id.strip()
        try:
            return volume(self._rpc.create_volume(req).volume)
        except Exception as err:
            raise map_rpc_error(err) from err

    def get(self, volume_id: str) -> Volume:
        try:
            resp = self._rpc.get_volume(pb.GetVolumeRequest(volume_id=volume_id))
            return volume(resp.volume, getattr(resp, "active_attachments", []))
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, *, workspace_id: str | None = None) -> list[Volume]:
        try:
            volumes: list[Volume] = []
            page_token = ""
            while True:
                req = pb.ListVolumesRequest(page_size=100, page_token=page_token)
                if workspace_id and workspace_id.strip():
                    req.workspace_id = workspace_id.strip()
                resp = self._rpc.list_volumes(req)
                volumes.extend(volume(item) for item in resp.volumes)
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return volumes
        except Exception as err:
            raise map_rpc_error(err) from err

    def resize(self, volume_id: str, size_bytes: int) -> Volume:
        try:
            return volume(
                self._rpc.resize_volume(
                    pb.ResizeVolumeRequest(
                        volume_id=volume_id, new_size_bytes=size_bytes
                    )
                ).volume
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def update(
        self, volume_id: str, *, name: str | None = None, tags: list[str] | None = None
    ) -> Volume:
        req = pb.UpdateVolumeRequest(volume_id=volume_id)
        if name is not None:
            req.name = name
        if tags is not None:
            if tags:
                req.tags.extend(_normalize_tags(tags))
            else:
                req.clear_tags = True
        try:
            return volume(self._rpc.update_volume(req).volume)
        except Exception as err:
            raise map_rpc_error(err) from err

    def delete(self, volume_id: str) -> None:
        _delete_backoff = [1.0, 2.0, 4.0, 8.0, 10.0]
        deadline = time.monotonic() + 60.0
        backoff_idx = 0
        while True:
            try:
                self._rpc.delete_volume(pb.DeleteVolumeRequest(volume_id=volume_id))
                return
            except Exception as err:
                mapped = map_rpc_error(err)
                if (
                    not isinstance(mapped, VolumeSyncPendingError)
                    or time.monotonic() >= deadline
                ):
                    raise mapped from err
                time.sleep(_delete_backoff[min(backoff_idx, len(_delete_backoff) - 1)])
                backoff_idx += 1

    def wait_ready(self, volume_id: str, *, timeout: float = 60) -> Volume:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            vol = self.get(volume_id)
            if vol.state == "AVAILABLE":
                return vol
            if vol.state == "DELETED":
                raise VolumeNotFoundError(volume_id)
            if vol.state == "DELETING":
                raise RuntimeError(f"volume entered terminal state: {vol.state}")
            time.sleep(0.5)
        raise TimeoutError(f"timeout waiting for volume {volume_id}")


class StorageConnections:
    """Workspace storage connections; credentials live in Luxor Secrets under the s3_storage scope."""

    def __init__(self, rpc) -> None:
        self._rpc = rpc

    def create(
        self,
        *,
        name: str,
        provider: str,
        bucket: str,
        auth_method: str,
        default_access: str,
        credentials: StorageConnectionCredentials,
        endpoint: str = "",
        region: str = "",
        workspace_id: str = "",
    ) -> StorageConnection:
        """``endpoint`` may be empty for AWS_S3 (derived from ``region``) and GCS; ``workspace_id`` defaults to the API key's."""
        req = _storage.create_connection_request(
            workspace_id=workspace_id, name=name, provider=provider, bucket=bucket, auth_method=auth_method,
            default_access=default_access, credentials=credentials, endpoint=endpoint, region=region,
        )
        try:
            return _storage.connection_from_proto((self._rpc.create_storage_connection(req)).connection)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, *, workspace_id: str = "") -> StorageConnectionList:
        try:
            response = self._rpc.list_storage_connections(pb.ListStorageConnectionsRequest(workspace_id=workspace_id))
            return _storage.connection_list_from_proto(response)
        except Exception as err:
            raise map_rpc_error(err) from err

    def update(
        self,
        connection_id: str,
        *,
        expected_revision: int,
        name: str | None = None,
        endpoint: str | None = None,
        region: str | None = None,
        default_access: str | None = None,
        credentials: StorageConnectionCredentials | None = None,
    ) -> StorageConnection:
        req = _storage.update_connection_request(
            connection_id, expected_revision=expected_revision, name=name, endpoint=endpoint, region=region,
            default_access=default_access, credentials=credentials,
        )
        try:
            return _storage.connection_from_proto((self._rpc.update_storage_connection(req)).connection)
        except Exception as err:
            raise map_rpc_error(err) from err

    def delete(self, connection_id: str, *, expected_revision: int) -> None:
        try:
            self._rpc.delete_storage_connection(
                pb.DeleteStorageConnectionRequest(connection_id=connection_id, expected_revision=expected_revision)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def test(self, connection_id: str) -> StorageConnectionTest:
        try:
            response = self._rpc.test_storage_connection(pb.TestStorageConnectionRequest(connection_id=connection_id))
            return _storage.connection_test_from_proto(response)
        except Exception as err:
            raise map_rpc_error(err) from err

    def get_defaults(self, *, workspace_id: str = "") -> StorageDefaults:
        try:
            response = self._rpc.get_storage_defaults(pb.GetStorageDefaultsRequest(workspace_id=workspace_id))
            return _storage.defaults_from_proto(response.defaults)
        except Exception as err:
            raise map_rpc_error(err) from err

    def save_defaults(self, defaults: StorageDefaults, *, expected_revision: int) -> StorageDefaults:
        """Replace the workspace's default mounts; pass the revision you read (0 before the first save)."""
        try:
            response = self._rpc.save_storage_defaults(_storage.save_defaults_request(defaults, expected_revision))
            return _storage.defaults_from_proto(response.defaults)
        except Exception as err:
            raise map_rpc_error(err) from err


class Snapshots:
    def __init__(self, rpc) -> None:
        self._rpc = rpc

    def create(
        self,
        session_id: str,
        *,
        name: str | None = None,
        expires_at: datetime | None = None,
        async_: bool = False,
    ) -> Snapshot:
        """Without async_, return once the snapshot is READY; call wait_durable before publishing it to the registry."""
        req = pb.CreateSnapshotRequest(session_id=session_id)
        if name:
            req.name = name
        ts = timestamp(expires_at)
        if ts:
            req.expires_at.CopyFrom(ts)
        setattr(req, "async", async_)
        try:
            return snapshot(self._rpc.create_snapshot(req).snapshot)
        except Exception as err:
            raise map_rpc_error(err) from err

    def create_async(
        self,
        session_id: str,
        *,
        name: str | None = None,
        expires_at: datetime | None = None,
    ) -> Snapshot:
        return self.create(session_id, name=name, expires_at=expires_at, async_=True)

    def create_and_wait(
        self, session_id: str, *, timeout: float = 300, name: str | None = None
    ) -> Snapshot:
        # Submit asynchronously so a slow capture cannot outlive a gateway timeout.
        created = self.create(session_id, name=name, async_=True)
        return self.wait_ready(created.id, timeout=timeout)

    def get(self, snapshot_id: str) -> Snapshot:
        try:
            return snapshot(
                self._rpc.get_snapshot(
                    pb.GetSnapshotRequest(snapshot_id=snapshot_id)
                ).snapshot
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def download_url(self, snapshot_id: str) -> SnapshotDownloadURL:
        try:
            resp = self._rpc.get_snapshot_download_url(
                pb.GetSnapshotDownloadURLRequest(snapshot_id=snapshot_id.strip())
            )
            return snapshot_download_url(resp)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, *, workspace_id: str | None = None) -> list[Snapshot]:
        try:
            snapshots: list[Snapshot] = []
            page_token = ""
            while True:
                req = pb.ListWorkspaceSnapshotsRequest(
                    page_size=100, page_token=page_token
                )
                if workspace_id and workspace_id.strip():
                    req.workspace_id = workspace_id.strip()
                resp = self._rpc.list_workspace_snapshots(req)
                snapshots.extend(snapshot(item) for item in resp.snapshots)
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return snapshots
        except Exception as err:
            raise map_rpc_error(err) from err

    def list_session(self, session_id: str) -> list[Snapshot]:
        try:
            snapshots: list[Snapshot] = []
            page_token = ""
            while True:
                resp = self._rpc.list_session_snapshots(
                    pb.ListSessionSnapshotsRequest(
                        session_id=session_id.strip(),
                        page_size=100,
                        page_token=page_token,
                    )
                )
                snapshots.extend(snapshot(item) for item in resp.snapshots)
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return snapshots
        except Exception as err:
            raise map_rpc_error(err) from err

    def list_dangling(self) -> list[Snapshot]:
        try:
            snapshots: list[Snapshot] = []
            page_token = ""
            while True:
                resp = self._rpc.list_dangling_snapshots(
                    pb.ListDanglingSnapshotsRequest(
                        page_size=100, page_token=page_token
                    )
                )
                snapshots.extend(snapshot(item) for item in resp.snapshots)
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return snapshots
        except Exception as err:
            raise map_rpc_error(err) from err

    def update(
        self,
        snapshot_id: str,
        *,
        name: str | None = None,
        expires_at: datetime | None = None,
        clear_expires_at: bool = False,
        tags: list[str] | None = None,
    ) -> Snapshot:
        if expires_at is not None and clear_expires_at:
            raise ValueError("expires_at and clear_expires_at are mutually exclusive")
        req = pb.UpdateSnapshotRequest(snapshot_id=snapshot_id.strip())
        if name is not None:
            req.name = name
        if clear_expires_at:
            req.clear_expires_at = True
        elif expires_at is not None:
            ts = timestamp(expires_at)
            if ts:
                req.expires_at.CopyFrom(ts)
        if tags is not None:
            normalized = [t.strip().lower() for t in tags if t.strip()]
            if normalized:
                req.tags.extend(normalized)
            else:
                req.clear_tags = True
        try:
            return snapshot(self._rpc.update_snapshot(req).snapshot)
        except Exception as err:
            raise map_rpc_error(err) from err

    def wait_durable(self, snapshot_id: str, *, timeout: float = 300) -> Snapshot:
        started = time.monotonic()
        deadline = started + timeout
        while time.monotonic() < deadline:
            try:
                snap = self.get(snapshot_id)
            except SnapshotNotFoundError:
                if time.monotonic() - started >= constants.SNAPSHOT_NOT_FOUND_GRACE:
                    raise
                time.sleep(2)
                continue
            if snap.state == "FAILED":
                msg = f"snapshot {snapshot_id} failed"
                if snap.failure_reason:
                    msg += f": {snap.failure_reason}"
                raise SnapshotFailedError(msg, failure_reason=snap.failure_reason)
            if snap.state in {"DELETED", "DELETING"}:
                raise SnapshotNotFoundError(snapshot_id)
            if snap.durability_state == "DURABLE":
                return snap
            if snap.durability_state == "PROPAGATION_FAILED":
                raise SnapshotNotDurableError(
                    f"snapshot {snapshot_id} durability propagation failed"
                )
            if snap.durability_state == "DURABLE_CEPH" and snap.propagation_error:
                raise SnapshotNotDurableError(
                    f"snapshot {snapshot_id} is on cluster storage but its upload failed: "
                    f"{snap.propagation_error}"
                )
            if snap.durability_state == "UNSPECIFIED" and snap.state == "READY":
                raise SnapshotNotDurableError(
                    f"snapshot {snapshot_id} has unspecified durability state; may predate durability tracking"
                )
            time.sleep(2)
        raise SnapshotWaitTimeoutError(
            f"timeout waiting for snapshot {snapshot_id} to become durable; "
            f"call wait_durable({snapshot_id!r}) to keep waiting"
        )

    def delete(self, snapshot_id: str) -> Snapshot:
        try:
            return snapshot(
                self._rpc.delete_snapshot(
                    pb.DeleteSnapshotRequest(snapshot_id=snapshot_id)
                ).snapshot
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def wait_ready(self, snapshot_id: str, *, timeout: float = 300) -> Snapshot:
        started = time.monotonic()
        deadline = started + timeout
        while time.monotonic() < deadline:
            try:
                snap = self.get(snapshot_id)
            except SnapshotNotFoundError:
                if time.monotonic() - started >= constants.SNAPSHOT_NOT_FOUND_GRACE:
                    raise
                time.sleep(constants.snapshot_ready_poll_delay(time.monotonic() - started))
                continue
            if snap.state == "READY":
                return snap
            if snap.state == "FAILED":
                reason = f": {snap.failure_reason}" if snap.failure_reason else ""
                raise SnapshotFailedError(
                    f"snapshot entered terminal state: FAILED{reason}",
                    failure_reason=snap.failure_reason,
                )
            if snap.state in {"DELETING", "DELETED"}:
                raise RuntimeError(f"snapshot entered terminal state: {snap.state}")
            time.sleep(constants.snapshot_ready_poll_delay(time.monotonic() - started))
        raise SnapshotWaitTimeoutError(
            f"timeout waiting for snapshot {snapshot_id}; it is still being created, "
            f"call wait_ready({snapshot_id!r}) to keep waiting"
        )


class Templates:
    def __init__(self, rpc, *, warning_handler: WarningHandler | None = None) -> None:
        self._rpc = rpc
        self._warning_handler = warning_handler

    def create(
        self,
        *,
        workspace_id: str | None = None,
        name: str,
        spec: TemplateSpec | None = None,
        base_image_id: str = "",
        setup_script: str = "",
        start_cmd: str | None = None,
        env: dict[str, str] | None = None,
        tags: list[str] | None = None,
        cpu_cores: int | None = None,
        memory_mb: int | None = None,
        disk_size_gb: int | None = None,
    ) -> Template:
        """Create a template.

        ``memory_mb`` is in MiB; ``disk_size_gb`` must be 0 or 5-100 GiB, where 0
        leaves the template without a disk default.
        """
        req = build_create_template_request(
            name=name,
            spec=spec,
            base_image_id=base_image_id,
            setup_script=setup_script,
            start_cmd=start_cmd,
            env=env,
            tags=tags,
            cpu_cores=cpu_cores,
            memory_mb=memory_mb,
            disk_size_gb=disk_size_gb,
        )
        if workspace_id and workspace_id.strip():
            req.workspace_id = workspace_id.strip()
        if spec is not None and (local := spec.local_context_to_upload()) is not None:
            archive = self._upload_context(local, req.workspace_id, _context.dockerfile_of(spec))
            req.builder_spec.CopyFrom(spec.with_uploaded_context(archive.sha256).to_proto())
        try:
            resp = self._rpc.create_template(req)
        except Exception as err:
            raise map_template_spec_error(err) from err
        warnings = template_warnings_from_proto(resp.warnings)
        emit_warnings(warnings, self._warning_handler, stacklevel=4)
        return replace(template(resp.template), warnings=warnings)

    def update(
        self,
        template_ref: Template | str,
        *,
        workspace_id: str | None = None,
        name: str | None = None,
        tags: list[str] | None = None,
        spec: TemplateSpec | None = None,
        base_image_id: str | None = None,
        setup_script: str | None = None,
        start_cmd: str | None = None,
        env: dict[str, str] | None = None,
        cpu_cores: int | None = None,
        memory_mb: int | None = None,
        disk_size_gb: int | None = None,
    ) -> Template:
        """Update a template.

        ``memory_mb`` is in MiB; ``disk_size_gb`` must be 0 or 5-100 GiB, where 0
        leaves the template without a disk default. Updates ignore ``workspace_id``
        and upload local build contexts to the template's workspace.
        """
        template_id = template_id_of(template_ref)
        req = build_update_template_request(
            template_id=template_id,
            name=name,
            tags=tags,
            spec=spec,
            base_image_id=base_image_id,
            setup_script=setup_script,
            start_cmd=start_cmd,
            env=env,
            cpu_cores=cpu_cores,
            memory_mb=memory_mb,
            disk_size_gb=disk_size_gb,
        )
        if spec is not None and (local := spec.local_context_to_upload()) is not None:
            target = self.get(template_id).workspace_id
            archive = self._upload_context(local, target, _context.dockerfile_of(spec))
            req.builder_spec.CopyFrom(spec.with_uploaded_context(archive.sha256).to_proto())
        try:
            resp = self._rpc.update_template(req)
        except Exception as err:
            raise map_template_spec_error(err) from err
        warnings = template_warnings_from_proto(resp.warnings)
        emit_warnings(warnings, self._warning_handler, stacklevel=4)
        return replace(template(resp.template), warnings=warnings)

    def upload_context(
        self, local: LocalContext, *, workspace_id: str | None = None
    ) -> TemplateContextArchive:
        """Archive a local directory and upload it as a build context.

        Skips the upload when the workspace already has an identical archive.
        Empty ``local.paths`` uploads the whole directory.
        """
        if not local.paths:
            local = replace(local, paths=(".",))
        return self._upload_context(local, (workspace_id or "").strip())

    def _upload_context(
        self, local: LocalContext, workspace_id: str, dockerfile=None
    ) -> TemplateContextArchive:
        with tempfile.TemporaryFile(prefix="luxor-build-context-", suffix=".tar.gz") as file:
            sha256, size = _context.write_context_archive(file, local)
            try:
                got = self._rpc.get_template_context(_context.get_context_request(workspace_id, sha256))
                return template_context_archive(got.context, uploaded=False)
            except Exception as err:
                if not _context.is_not_found(err):
                    raise map_rpc_error(err) from err
            begun = _call(
                self._rpc.begin_template_context_upload,
                _context.begin_upload_request(workspace_id, sha256, size, dockerfile),
            )
            if not begun.upload_id:
                return template_context_archive(begun.context, uploaded=False)
            for part in range(1, begun.part_count + 1):
                data = _context.read_part(file, part, begun.part_size_bytes)
                _call(
                    self._rpc.upload_template_context_part,
                    _context.upload_part_request(workspace_id, sha256, begun.upload_id, part, data),
                )
            done = _call(
                self._rpc.complete_template_context_upload,
                _context.complete_upload_request(workspace_id, sha256, begun.upload_id),
            )
        return template_context_archive(done.context, uploaded=True)

    def get(self, template_ref: Template | str) -> Template:
        req = template_pb.GetTemplateRequest(template_id=template_id_of(template_ref))
        try:
            return template(self._rpc.get_template(req).template)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(
        self, *, workspace_id: str | None = None, tags: list[str] | None = None
    ) -> list[Template]:
        try:
            templates: list[Template] = []
            page_token = ""
            while True:
                req = template_pb.ListTemplatesRequest(
                    page_size=100,
                    page_token=page_token,
                    tags=_normalize_tags(tags or []),
                )
                if workspace_id and workspace_id.strip():
                    req.workspace_id = workspace_id.strip()
                resp = self._rpc.list_templates(req)
                templates.extend(template(item) for item in resp.templates)
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return templates
        except Exception as err:
            raise map_rpc_error(err) from err

    def build(
        self,
        template_ref: Template | str,
        *,
        build_env: dict[str, str] | None = None,
        build_secrets: dict[str, str] | None = None,
        publish_raw_image: bool | None = None,
        wait_for_completion: bool = False,
        timeout: float = 600,
        on_event: Callable[[TemplateBuildEvent], None] | None = None,
        cancel_event=None,
    ) -> TemplateBuild:
        """Start a remote build; returns immediately unless waited.

        ``build_env`` values are frozen into this build without mutating the
        template. ``build_secrets`` are explicit request-time values (never
        persisted in the template or spec hash). ``cancel_event`` (``threading.Event``)
        stops local observation only; use ``cancel_build`` to cancel remotely.
        Local timeout and event-handler errors are propagated unchanged.
        """
        req = template_pb.BuildTemplateRequest(
            template_id=template_id_of(template_ref)
        )
        req.build_env.update(dict(build_env or {}))
        req.build_secrets.update(dict(build_secrets or {}))
        if publish_raw_image is not None:
            req.publish_raw_image = publish_raw_image
        try:
            resp = self._rpc.build_template(req)
        except Exception as err:
            raise map_template_spec_error(err) from err
        warnings = template_warnings_from_proto(resp.warnings)
        emit_warnings(warnings, self._warning_handler, stacklevel=4)
        build = replace(template_build(resp.build), warnings=warnings)
        if wait_for_completion:
            completed = self.wait_build(
                build.id, timeout=timeout, on_event=on_event, cancel_event=cancel_event
            )
            return replace(completed, warnings=warnings)
        return build

    def get_build(self, build_ref: TemplateBuild | str) -> TemplateBuild:
        req = template_pb.GetTemplateBuildRequest(build_id=build_id_of(build_ref))
        try:
            return template_build(self._rpc.get_template_build(req).build)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list_active_builds(
        self, template_ref: Template | str
    ) -> list[TemplateBuild]:
        req = template_pb.ListActiveTemplateBuildsRequest(
            template_id=template_id_of(template_ref)
        )
        try:
            resp = self._rpc.list_active_template_builds(req)
            return [template_build(item) for item in resp.builds]
        except Exception as err:
            raise map_rpc_error(err) from err

    def wait_build(
        self,
        build_ref: TemplateBuild | str,
        *,
        timeout: float = 600,
        on_event: Callable[[TemplateBuildEvent], None] | None = None,
        cancel_event=None,
    ) -> TemplateBuild:
        """Wait for (or reconnect to) a build, replaying ordered events.

        Events are deduplicated internally, so reconnecting replays the full
        ordered history exactly once through ``on_event``. Local cancellation
        (``cancel_event`` set, or interrupting the call) never cancels the
        remote build. A failed build raises ``TemplateBuildFailedError``
        carrying the final redacted build. Local timeout and event-handler
        errors are propagated unchanged.
        """
        build_id = build_id_of(build_ref)
        deadline = time.monotonic() + timeout
        seen_events = 0
        build = None
        while time.monotonic() < deadline:
            if cancel_event is not None and cancel_event.is_set():
                raise TemplateBuildWaitCancelledError(
                    f"wait for template build {build_id} cancelled locally", build
                )
            build = self.get_build(build_id)
            if on_event is not None:
                for event in build.events[seen_events:]:
                    on_event(event)
                seen_events = len(build.events)
            if build.state == "READY":
                return build
            if build.state == "FAILED":
                raise template_build_failed_error(build)
            if cancel_event is not None:
                if cancel_event.wait(0.5):
                    raise TemplateBuildWaitCancelledError(
                        f"wait for template build {build_id} cancelled locally",
                        build,
                    )
            else:
                time.sleep(0.5)
        raise _TemplateBuildWaitTimeout(f"timeout waiting for template build {build_id}")

    def cancel_build(self, build_ref: TemplateBuild | str) -> TemplateBuild:
        """Explicitly cancel the remote build; returns the terminal build."""
        req = template_pb.CancelTemplateBuildRequest(build_id=build_id_of(build_ref))
        try:
            return template_build(self._rpc.cancel_template_build(req).build)
        except Exception as err:
            raise map_rpc_error(err) from err

    def delete(self, template_ref: Template | str) -> Template:
        req = template_pb.DeleteTemplateRequest(
            template_id=template_id_of(template_ref)
        )
        try:
            return template(self._rpc.delete_template(req).template)
        except Exception as err:
            raise map_rpc_error(err) from err


def _call(method, req):
    try:
        return method(req)
    except Exception as err:
        raise map_rpc_error(err) from err


def _normalize_tags(tags: list[str]) -> list[str]:
    return [tag.strip().lower() for tag in tags if tag.strip()]


def template_id_of(value: Template | str) -> str:
    """Resource objects are the documented inputs; raw IDs stay a fallback."""
    candidate = value if isinstance(value, str) else getattr(value, "id", None)
    if not isinstance(candidate, str) or not candidate.strip():
        raise ValueError("template requires an id or a Template object")
    return candidate.strip()


def build_id_of(value: TemplateBuild | str) -> str:
    candidate = value if isinstance(value, str) else getattr(value, "id", None)
    if not isinstance(candidate, str) or not candidate.strip():
        raise ValueError("build requires an id or a TemplateBuild object")
    return candidate.strip()


_SPEC_LEGACY_CONFLICT = (
    "spec cannot be combined with legacy template fields"
    " (base_image_id, setup_script, start_cmd, env, resources)"
)


def build_create_template_request(
    *,
    workspace_id: str | None = None,
    name: str,
    spec: TemplateSpec | None = None,
    base_image_id: str = "",
    setup_script: str = "",
    start_cmd: str | None = None,
    env: dict[str, str] | None = None,
    tags: list[str] | None = None,
    cpu_cores: int | None = None,
    memory_mb: int | None = None,
    disk_size_gb: int | None = None,
) -> "template_pb.CreateTemplateRequest":
    """Build a CreateTemplateRequest. Shared by the sync and async clients."""
    if spec is not None:
        if (
            base_image_id
            or setup_script
            or start_cmd is not None
            or env
            or cpu_cores
            or memory_mb
            or disk_size_gb
        ):
            raise ValueError(_SPEC_LEGACY_CONFLICT)
        spec._validate_for_submission()
    validate_template_resources(cpu_cores, memory_mb, disk_size_gb)

    req = template_pb.CreateTemplateRequest(
        name=name,
        base_image_id=base_image_id,
        setup_script=setup_script,
        env_vars=dict(env or {}),
    )
    if workspace_id and workspace_id.strip():
        req.workspace_id = workspace_id.strip()
    if spec is not None:
        req.builder_spec.CopyFrom(spec.to_proto())
    if start_cmd is not None:
        req.start_cmd = start_cmd
    if tags:
        req.tags.extend(_normalize_tags(tags))
    if cpu_cores or memory_mb or disk_size_gb:
        req.resources.CopyFrom(
            template_pb.TemplateResources(
                cpu_cores=cpu_cores or 0,
                memory_mb=memory_mb or 0,
                disk_size_gb=disk_size_gb or 0,
            )
        )
    return req


def build_update_template_request(
    *,
    template_id: str,
    name: str | None = None,
    tags: list[str] | None = None,
    spec: TemplateSpec | None = None,
    base_image_id: str | None = None,
    setup_script: str | None = None,
    start_cmd: str | None = None,
    env: dict[str, str] | None = None,
    cpu_cores: int | None = None,
    memory_mb: int | None = None,
    disk_size_gb: int | None = None,
) -> "template_pb.UpdateTemplateRequest":
    """Build an UpdateTemplateRequest; typed spec updates replace atomically."""
    if spec is not None:
        if (
            base_image_id is not None
            or setup_script is not None
            or start_cmd is not None
            or env
            or cpu_cores
            or memory_mb
            or disk_size_gb
        ):
            raise ValueError(_SPEC_LEGACY_CONFLICT)
        spec._validate_for_submission()
    validate_template_resources(cpu_cores, memory_mb, disk_size_gb)

    req = template_pb.UpdateTemplateRequest(template_id=template_id)
    if name is not None:
        req.name = name
    if spec is not None:
        req.builder_spec.CopyFrom(spec.to_proto())
    if base_image_id is not None:
        req.base_image_id = base_image_id
    if setup_script is not None:
        req.setup_script = setup_script
    if start_cmd is not None:
        req.start_cmd = start_cmd
    if env:
        req.env_vars.update(dict(env))
    if cpu_cores or memory_mb or disk_size_gb:
        req.resources.CopyFrom(
            template_pb.TemplateResources(
                cpu_cores=cpu_cores or 0,
                memory_mb=memory_mb or 0,
                disk_size_gb=disk_size_gb or 0,
            )
        )
    if tags is not None:
        normalized = _normalize_tags(tags)
        if normalized:
            req.tags.extend(normalized)
        else:
            req.clear_tags = True
    return req
