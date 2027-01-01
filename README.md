# Luxor Python SDK

Python SDK for [Luxor Sandbox](https://luxor.ai/docs/sandbox/sdk): cloud sandboxes (microVMs) for AI agents and code execution on Luxor Agent Cloud.

```bash
pip install luxor-ai
```

```python
from luxor_ai import Sandbox
```

> The SDK was published as `tenki`. `pip install tenki` keeps working and
> publishes the same code at the same version, and `import tenki` and
> `import tenki_sandbox` still resolve to the same SDK as `import luxor_ai`.

## Protobuf compatibility

The SDK supports `protobuf>=5.29.5` with no upper bound. Its Python bindings are
temporarily generated with protobuf 5.29.5 so applications that require
`protobuf<6` can install the SDK alongside dependencies such as Memori.

Protobuf 6.31.x emits a benign warning when it loads 5.29.5-generated bindings.
If a test suite pins that runtime and promotes warnings to errors, scope the
exception narrowly instead of disabling protobuf's runtime checks:

```toml
[tool.pytest.ini_options]
filterwarnings = [
  "ignore:Protobuf gencode version 5\\.29\\.5 is exactly one major version older than the runtime version 6\\.31\\..*:UserWarning:google\\.protobuf\\.runtime_version",
]
```

For local SDK tests, run `./scripts/test.sh`; it installs test dependencies in
a versioned user cache when needed.

```python
from luxor_ai import Sandbox

# create() waits by default via a single server-held request and returns an
# exec-ready sandbox with data-plane access primed (wait=False to skip).
with Sandbox.create(cpu_cores=2, memory_mb=4096) as sb:
    result = sb.exec("python3", "-c", "print('hello')")
    result.check()
    print(result.stdout_text)

    # fs paths are relative to the sandbox workdir (absolute paths must stay inside it)
    sb.fs.write_text("input.txt", "data")
    print(sb.fs.read_text("input.txt"))

    preview = sb.expose_port(3000, ttl=3600)
    print(preview.url)
```

The API key determines the Workspace automatically; ordinary Sandbox calls do not require a Workspace ID.

## Streaming without retaining output

Pass `stream_only=True` to `sandbox.start(...)` to receive stdout and stderr chunks without retaining their history.
Consume both `proc.stdout` and `proc.stderr` while the command runs.
Streaming-only mode bounds each unread output queue and pauses the producer when that queue is full until its reader frees capacity.
Waiting without consuming stdout and stderr can block completion.
Cancel an unused output stream with `proc.stdout.cancel()` or `proc.stderr.cancel()`; the async API uses `await` for these calls.
A `wait(timeout=...)` timeout in streaming-only mode cancels output delivery to unblock the pump while SIGKILL terminates the command, and a later `wait()` can return its exit metadata.
`proc.wait()` returns exit status, timing, and disk metadata, with empty stdout and stderr.
The default remains output collection, including `sandbox.exec(...)`.
The asyncio API accepts the same option and requires consuming both streams with `async for`.

## Releasing a sandbox handle

Call `sandbox.release()` or `await sandbox.release()` for the asyncio API after finishing active commands.
Release stops credential renewal and frees this handle's local data-plane connection while the sandbox keeps running.
It is idempotent and prevents context-manager exit from terminating the sandbox.
The released handle cannot start new data-plane operations; use `client.get(sandbox.id)` or its async equivalent to obtain another handle.
An explicit `close()` still terminates the sandbox after release.
Release does not close the shared SDK client.
`detach()` continues to skip context-manager termination while keeping the handle usable; use `release()` when you also want to free its data plane.

## Tailnet attachment

Use `TailnetAuthKey` so `str()` and `repr()` redact the credential.
`wait_for_online` keeps the sandbox in creation until Luxor verifies the registered node.

```python
import os

from luxor_ai import Sandbox, TailnetAttachment, TailnetAuthKey, TailnetPort

sb = Sandbox.create(
    tailnet=TailnetAttachment(
        auth_key=TailnetAuthKey(os.environ["TAILNET_AUTH_KEY"]),
        tags=("tag:sandbox",),
        expose_ports=(3000,),
        exposed_ports=(TailnetPort(6081, "udp"),),
        accept_routes=True,
        wait_for_online=True,
    )
)
print(sb.tailnet_status.state, sb.tailnet_status.fqdn)
```

The direct key is write-only and never appears in `SandboxInfo`.
The server may reject options from later milestones, including wake-on-connect and recreate-on-resume.

## Durable pause

File operations and commands (`exec`, `start`, and `shell`) automatically resume a paused sandbox before they start.
Concurrent calls on the same sandbox share the resume. Resuming restarts compute billing.
Pass `auto_resume=False` to `Client`, `AsyncClient`, `Sandbox.create`, or `AsyncSandbox.create` to keep the paused-state error.
If another client pauses the sandbox, call `sb.refresh()` or get a fresh handle with `client.get(sb.id)` before using it.

`pause()` returns once the sandbox is `PAUSED`: the memory checkpoint is on the host and the RBD rootfs image is finalized.
Ceph and R2 replication continue in the background after it returns.
It requests the pause asynchronously and polls like `wait_paused()` for up to 180 seconds, raising `PauseFailedError` if a verified rollback restores `RUNNING`.
`pause_async()` returns after the service durably accepts the request and moves the sandbox to `PAUSING` on a node that supports asynchronous pause.
Acceptance does not mean the VM has stopped, so call `wait_paused()` before resuming or relying on the checkpoint.
It returns at `PAUSED` and raises `PauseFailedError` if a verified rollback restores `RUNNING`.
Pass `timeout=0` to wait without a deadline.
For explicit local cancellation, pass a `threading.Event` as `cancel_event`; cancellation raises `PauseWaitCancelledError` and leaves the remote pause running.

```python
sb.pause_async()
sb.wait_paused(timeout=0)
```

`AsyncSandbox` exposes the same operation through `await sb.pause_async()` and `await sb.wait_paused(timeout=0)`.
Its wait accepts an `asyncio.Event` or `threading.Event`, and normal task cancellation also stops local observation without cancelling the remote pause.
A `LOCAL_READY` pause snapshot resumes on the host that captured it.
`DURABLE_CEPH` snapshots can resume on a capability-matched host in the same datacenter while R2 replication continues.
`DURABLE` snapshots are portable to eligible hosts.

`snapshot.durability_state` reports which of these a snapshot has reached, and `snapshot.propagation_error` holds the last upload error.
`client.snapshots.wait_durable(snapshot_id)` returns once it is `DURABLE`.
It raises `SnapshotNotDurableError` if the upload ends without getting there, such as a `DURABLE_CEPH` snapshot with a `propagation_error`.
It raises `SnapshotFailedError` if the snapshot itself failed, and `SnapshotNotFoundError` if it was deleted.
If `timeout` (300 seconds by default) passes first, it raises `SnapshotWaitTimeoutError`; the upload is not cancelled, so call `wait_durable` again to keep waiting.
`SnapshotFailedError` is also a `RuntimeError`, and `SnapshotWaitTimeoutError` is also a `TimeoutError`, the types that earlier versions raised.

`allow_inbound` and `allow_outbound` both default to `True` on `create()`, so a new sandbox reaches the
internet and can expose ports without passing either argument. Both are create-time settings and cannot be
changed on an existing sandbox; `sandbox.info.inbound_enabled` / `sandbox.info.outbound_enabled` report what
a sandbox was created with.

Restrict outbound access with `allow_domains` and `allow_cidrs`. A sandbox that may only reach PyPI:

```python
sb = Sandbox.create(
    allow_domains=["pypi.org", "*.pypi.org", "files.pythonhosted.org"],
)
```

`allow_outbound=False` still blocks everything, regardless of `allow_domains`/`allow_cidrs`.
The allowlist is checked against the names the sandbox resolves, the TLS server name (SNI), and the plaintext HTTP `Host`.
`*.example.com` matches one subdomain label and `**.example.com` matches subdomains at any depth; neither matches `example.com` itself.
Connections can only reach addresses that an allowed name resolved to or that fall in an allowed CIDR; traffic to an allowed CIDR is not inspected unless the sandbox uses outbound secret injection.
UDP port 443 (HTTP/3, QUIC) is blocked for sandboxes with a domain allowlist, so clients fall back to HTTPS over TCP.
Unless the sandbox uses outbound secret injection, HTTPS is not decrypted, so another site on the same CDN as an allowed name can be reached by sending its name in the encrypted `Host` header.
Without HTTPS interception, other ports remain open to addresses an allowed name resolves to.
Read the allowlist back from `sb.info.egress`.

### Restricted network

New sandboxes in a workspace that hasn't purchased credits can only reach a list of common developer services (package registries, Git hosting, container registries, AI model providers) on TCP ports 80, 443 and 22.
Creating one returns a `SandboxWarningCode.RESTRICTED_NETWORK` warning, and `sb.network_mode` is `"RESTRICTED"` with `sb.network_restriction_reason` `"NEVER_PURCHASED"`; otherwise `network_mode` is `"FULL"`.
`allow_domains` narrows that list: domains outside it are dropped, and create fails when none remain. `allow_cidrs` is rejected.
`sb.info.egress` still returns only the allowlist you passed.
To get full network access, purchase credits and create a new sandbox.

### Inspecting HTTPS requests

With `intercept_https=True`, the egress proxy terminates the session's HTTPS with a managed CA the guest trusts, and a request whose `Host` differs from the TLS server name gets 421.
It requires `allow_domains`.
The `http_rules` then decide which requests pass: each HTTP request must match one rule's domains, methods and path, or it gets 403 `egress_http_rule_denied`.
Domains use the allowlist grammar plus `*`, empty methods match any method, and the path is exact, a prefix, or an RE2 regex that must match the whole escaped path (the query is not matched).
Without rules, every request to an allowed domain passes.

Read-only access to package registries, plus `git clone` (but not `git push`) from GitHub:

```python
from luxor_ai import EgressHttpRule, Sandbox

registries = ("github.com", "codeload.github.com", "pypi.org", "files.pythonhosted.org")
sb = Sandbox.create(
    allow_domains=list(registries),
    intercept_https=True,
    http_rules=[
        EgressHttpRule(domains=registries, methods=("GET", "HEAD")),
        EgressHttpRule(
            domains=("github.com",),
            methods=("POST",),
            path_regex=r"^/[^/]+/[^/]+(\.git)?/git-upload-pack$",
        ),
    ],
)
```

With interception enabled, public traffic is limited to TCP 80/443 through the proxy.
Other public ports and protocols are blocked by default.
Interception speaks HTTP/1.1 only, and WebSocket upgrades get 501.
Git smart HTTP, pip, npm, cargo, Go modules and Maven all work over HTTP/1.1.
The CA is installed at `/usr/local/share/ca-certificates/tenki-egress.crt` and added to the system bundle; unless you set them, `NODE_EXTRA_CA_CERTS` points at the CA and `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` at the system bundle.
The JVM reads none of those: for Maven or Gradle, import the CA into the JVM truststore (`keytool -importcert -cacerts -noprompt -alias tenki-egress -file /usr/local/share/ca-certificates/tenki-egress.crt`) or pass a truststore that has it through `JAVA_TOOL_OPTIONS`.

### Additional public ports

Use `allowed_ports` to allow extra TCP ports with HTTPS interception enabled.
The policy accepts up to 64 ports from 1 to 65535.
Destination and workspace restrictions still apply; ports 80/443 always use the proxy, and DNS stays on the controlled resolver.
Additional ports bypass HTTP inspection, so allowing port 22 permits Git over SSH, including pushes.
Tailnet traffic and internal services keep their existing access rules.

```python
session = client.create(
    allow_domains=["github.com"],
    intercept_https=True,
    allowed_ports=[22],
)
```

### Named egress policies

Save a policy once per workspace, from the SDK or with `luxor sandbox egress-policies create`:

```python
from luxor_ai import Client, EgressHttpRule

policy = Client().egress_policies.create(
    "registries",
    allow_domains=["github.com", "pypi.org", "files.pythonhosted.org"],
    intercept_https=True,
    http_rules=[EgressHttpRule(domains=("*",), methods=("GET", "HEAD"))],
)
```

`egress_policies.get`, `list`, `update` and `delete` take a name or ID; `update` and `delete` need the current `expected_revision` and fail when another change landed first.
`AsyncClient().egress_policies` has the same methods.
Then pin policies by name:

```python
sb = Sandbox.create(
    egress_policies=["registries", "github-read"],
    allow_domains=["api.example.com"],
)
```

The server merges the named policies with the inline options: domains, CIDRs and additional ports are combined, HTTPS interception is on if any of them asks for it, and the HTTP rules are concatenated.
The merged policy must pass the same checks and limits as an inline one.
An unknown name fails the create with `NotFound` naming every missing policy.
The session keeps the merged copy, so editing or deleting a named policy later does not change it.
`sb.info.egress.policy_names` reads the pinned names back, and the other fields of `sb.info.egress` hold the merged policy.
`AsyncSandbox.create` takes the same `egress_policies` argument.

## Resume

`resume()` returns once the sandbox is `RUNNING`, so the next call can use it right away.
It raises `ResumeFailedError` with the restore error if the sandbox falls back to `PAUSED`.
If the client `timeout` passes first, it raises `ResumeWaitTimeoutError`; the resume may still land, so call `wait_resumed()` to keep waiting.
Calling `resume()` on a sandbox that is already `RESUMING` joins that resume instead of failing.
`resume_async()` returns once the service accepts the resume, usually with the sandbox in `RESUMING`.
Call `wait_resumed()` before running commands.
It returns at `RUNNING`, raises `ResumeFailedError` if the resume fails, and raises `ResumeWaitTimeoutError`, a `TimeoutError`, after `timeout` seconds (default 180).
For explicit local cancellation, pass a `threading.Event` as `cancel_event`; cancellation raises `ResumeWaitCancelledError` and leaves the remote resume running.

```python
sb.resume_async()
sb.wait_resumed()
```

`AsyncSandbox` exposes the same operation through `await sb.resume_async()` and `await sb.wait_resumed()`.
Its wait accepts an `asyncio.Event` or `threading.Event`.

## What survives a pause

Pause captures the VM's full memory, not only its disk: a resumed sandbox is the
same running machine, not a reboot. Processes keep their PIDs and their in-memory
state, and the guest clock stops for the duration of the pause.

`/tmp` is cleared across a pause. Keep durable state under `/home/tenki`, which
is preserved.

The kernel boot ID (`/proc/sys/kernel/random/boot_id`) changes on every resume,
so it can't tell a resume from a restart. Memory-backed paths such as `/dev/shm`
survive a pause but not a restart, so a token written there can.

While a sandbox is paused it serves no traffic: preview requests return `404`
until it resumes. The client connection itself is not dropped — a held
keep-alive connection returns `200` again after resume — so treat a paused
sandbox as unavailable rather than disconnected.

SSH is different: a held transport fails on use while paused and does not
recover after resume, so reconnect rather than retry on it. A fresh
connection succeeds as soon as the sandbox is `RUNNING` again.

```python
sb.exec("bash", "-lc", "echo hello > ~/marker")
sb.exec("bash", "-lc", "setsid nohup sleep 3600 >/dev/null 2>&1 </dev/null &")
pid = sb.exec("bash", "-lc", "pgrep -n sleep").stdout.decode().strip()

sb.pause()
sb.resume()

assert sb.exec("bash", "-lc", "cat ~/marker").stdout == b"hello\n"
assert sb.exec("bash", "-lc", f"kill -0 {pid} && echo alive").stdout == b"alive\n"
```

`examples/pause_preserves_memory.py` extends this to prove the memory claim
directly: it hashes a multi-megabyte buffer that only ever exists in RAM and
re-reads it from the same process after resume.

## Async (asyncio)

`AsyncClient` / `AsyncSandbox` expose the same surface with native `async`/`await`,
built on `grpc.aio` — no `asyncio.to_thread` wrapping required. Use it inside any
asyncio server (FastAPI, aiohttp, etc.).

```python
import asyncio
from luxor_ai import AsyncSandbox


async def main():
    async with await AsyncSandbox.create(cpu_cores=2) as sb:
        result = await sb.exec("python3", "-c", "print('hello')")
        result.check()
        print(result.stdout_text)

        await sb.fs.write_text("input.txt", "data")
        print(await sb.fs.read_text("input.txt"))

        proc = await sb.start("bash", "-lc", "read name; echo hi $name")
        await proc.write_stdin("luxor\n")
        await proc.close_stdin()
        async for chunk in proc.stdout:
            print(chunk.decode(), end="")
        (await proc.wait()).check()


asyncio.run(main())
```

The sync `Client` / `Sandbox` remain available for non-async consumers. SSH,
`dial`, and host-port tunnels are also async: `AsyncSandbox.ssh()` returns an
`AsyncSSHConn` (raw async `read`/`write`/`close`, matching the TS/Go SDKs; needs
the `luxor-ai[async]` extra for `websockets`), `dial()` returns an
`AsyncDialConn`, and `expose_host_port()` / `expose_host_port_resilient()` return
async tunnels with `await tunnel.terminated.wait()` and `on_terminated` callbacks.
For sync and async resilient tunnels, `address, port = tunnel.endpoint()` reads
one established connection. It retains the last endpoint during reconnect and after close.

## Auth

Auth resolution:

1. `auth_token=` passed to `Client` or `Sandbox.create`
2. `api_key=`, an alias for `auth_token`
3. `LUXOR_AUTH_TOKEN`
4. `LUXOR_API_KEY`
5. `TENKI_AUTH_TOKEN`
6. `TENKI_API_KEY`

Credentials must be an API key or service token starting with `lx_` (`tk_` is still accepted). Missing
credentials raise `MissingAuthTokenError`; nonempty credentials with any other
prefix raise `InvalidAuthTokenError`. Blank or whitespace-only values count as
absent. Requests authenticate with an `Authorization: Bearer` header.

`LUXOR_API_KEY` is only used when it starts with `lx_` or `tk_`; any other value is ignored.

### Migrating to v0.7.0

Version 0.7.0 removes the generated workspace settings and pause-retention RPCs.
Use `get_usage()` for read-only workspace usage and limit data. Its shared
concurrency entry now uses the `max_concurrent_jobs` key.

### Migrating to v0.6.0

Version 0.6.0 removes the `cookie_name` client and sandbox option and support
for Ory session tokens and browser cookie values. Pass an `lx_` API key or
service token through `auth_token`; the SDK sends it as an
`Authorization: Bearer` credential.

`LUXOR_API_ENDPOINT` or `LUXOR_API_URL` points the client at another API host such as
`https://api.luxor.ai`; `TENKI_API_ENDPOINT` and legacy `TENKI_API_URL` are still accepted when no `LUXOR_*` URL is set. Every
`LUXOR_*` variable takes precedence over its `TENKI_*` equivalent.

## Process API

`exec` collects stdout/stderr and returns a result:

```python
result = sb.exec("npm", "test", cwd="app", timeout=60, env={"CI": "1"})
print(result.stdout_text)
result.check()
```

Argv may be passed as separate arguments or as a single list:

```python
sb.exec("sh", "-c", "echo hi")
sb.exec(["sh", "-c", "echo hi"])  # equivalent
```

Pass `max_output_bytes` to keep at most that many bytes of each of stdout and stderr.
The command keeps running and the rest is dropped; `result.stdout_truncated` and `result.stderr_truncated` say whether anything was.
`start` takes the same cap: iterating `proc.stdout` still yields every chunk, and only what `wait()` returns is capped.
The default, `None` or `0`, keeps all output, and a negative value raises `InvalidArgumentError` before the command runs.

`start` returns a live process:

```python
proc = sb.start("bash", "-lc", "read name; echo hello $name")
proc.write_stdin("luxor\n")
proc.close_stdin()
for chunk in proc.stdout:
    print(chunk.decode(), end="")
proc.wait().check()
```

Signals are enqueued, not awaited: neither call waits for the process to die —
matching `subprocess.Popen.kill()` — and `wait()` is what blocks until it is
actually dead:

```python
proc = sb.start("sleep", "3600")
proc.signal("SIGTERM")  # returns once the frame is queued
result = proc.wait()  # returns once the process has exited
print(result.signal)  # "terminated"
```

The two differ before the process has started. `signal()` waits for the guest to
acknowledge the spawn first, so on a slow start it blocks for up to 30s and
raises `TimeoutError` if the acknowledgement never arrives. `kill()` skips that
wait and always returns immediately, which makes it the safer call during
startup.

`result.signal` carries the guest's own name for the signal, not the name you
passed: SIGTERM reports `"terminated"` and SIGKILL reports `"killed"`. Compare
against those values, not against `"TERM"`/`"KILL"`.

`kill()` takes no argument and always sends SIGKILL; use `signal(name)` for
anything else. `signal()` accepts `KILL`, `TERM`, `INT`, `HUP`, `USR1` and
`USR2` (with or without the `SIG` prefix) and raises `ValueError` for anything
else — note the Go and TypeScript SDKs silently downgrade an unknown signal to
SIGTERM instead. One name escapes the check: `signal("unspecified")` is accepted
and sends the protobuf zero value, which the guest maps to no signal at all, so
it is a silent no-op rather than a `ValueError`. Do not port that no-op to the
other SDKs — Go and TypeScript map `unspecified` to SIGTERM like any other
unrecognized name, so there it **terminates** the process.

After a normal exit both calls are no-ops rather than errors. The one exception:
if the handle already failed with a stream error, `signal()` re-raises that
error, while `kill()` stays silent unconditionally.

`wait(timeout=...)` sends SIGKILL and raises `TimeoutError` when the timeout
expires. Once the process is running the handle stays usable, so you can call
`wait()` again for the exit result. Do not rely on that during startup: if the
timeout expires while the run stream is still being established, the SIGKILL it
sends also cancels the establishment retry, and every later `wait()` raises the
underlying stream error instead of returning a result.

The asyncio client mirrors this exactly: `await proc.signal(...)` and
`await proc.kill()` resolve at enqueue, `await proc.wait()` at exit.

Process lifetime is bound to the Run stream, not to the handle. Once that stream
tears down — the connection breaks, or the edge times the idle connection out
(~30s) — the platform sends SIGTERM, escalates to SIGKILL after 5s and reaps
within 10s.

Dropping the handle does **not** close the stream on its own: the pump thread
keeps reading until the process exits or the stream fails. An abandoned process
can keep running, and one that keeps writing output keeps its own stream alive
indefinitely. To stop a process, signal it and `wait()` rather than abandoning
it. There is no reattach.

Use `shell()` when you want shell parsing:

```python
sb.shell("python3 -m http.server 3000 >/home/tenki/server.log 2>&1 &")
```

### Running as another user

Commands run as the session user. Set `user` to run one as another guest
account: the guest resolves the name in its own account database and runs the
command with that account's uid, groups, `HOME`, `USER` and `LOGNAME`, so
`user="root"` gets uid 0 with full capabilities. A name the guest does not have
fails the command instead of falling back to the session user, and a sandbox
whose host or guest agent predates it refuses the command
instead of running it as the session user. The command starts in the sandbox workdir unless
you pass `cwd`, as any command does, and a directory the account cannot enter fails the command.
`privileged=True` instead runs as root with the session user's environment; prefer `user="root"` unless you need that.

```python
sb.exec("sh", "-lc", "id -u && apt-get install -y jq", user="root")
```

File calls take the same user: `user=` on a read, write, their streams, stat, mkdir, remove or list
acts with that account's exact permissions, so it reaches whatever the account can and nothing more, and files it
creates are owned by it. Relative paths resolve against the sandbox workdir. Replacing an existing file needs write
permission on that file and keeps its permission bits; writes never follow a final symlink and never set setuid,
setgid or sticky bits. A sandbox whose host or guest agent predates it refuses the call before sending it.

```python
sb.fs.write_text("/home/alice/notes.txt", "hi", user="alice")
```

### Timeouts

Commands are unbounded by default — omit `timeout` or pass `0`. A positive
`timeout` is sent to the guest-agent, which enforces it: on expiry it signals the
process (`SIGTERM`, escalating to `SIGKILL`) and reports the run as timed out.

That is **not** an exception — it comes back as an ordinary `CommandResult` with
`timed_out` set and `ok` false, carrying the output captured before the budget
expired:

```python
result = sb.exec("npm", "ci", timeout=120)
if result.timed_out:
    # result.reason is "timeout", or "grace_timeout" when the guest could not
    # reap the process. Partial output usually shows where it stalled.
    print(result.reason, result.stdout_text)
```

Passing `check=True` raises `CommandFailedError` for a timed-out run, since
`ok` is false.

The guest caps the request at its own configured maximum command timeout, and
older guest-agents accept `timeout` but ignore it, leaving the run unbounded.

`Process.wait(timeout=...)` is a separate, local bound: it limits how long _your
call_ blocks and raises the builtin `TimeoutError`, saying nothing about the
command's own fate.

### Background processes and long-running services

Note the redirect in the `shell()` example above — it is required, not stylistic.
A command returns when its **stdout and stderr reach EOF**, not when the shell
exits. A backgrounded process inherits both streams and holds them open, so this
waits for the server rather than the shell:

```python
sb.shell("python3 -m http.server 3000 &")  # hangs
```

Redirecting only stdout is not enough — stderr still holds the stream open — and
`nohup` does not help, because it blocks `SIGHUP` rather than stream inheritance.
This is standard POSIX behavior, the same as `subprocess.run(...,
capture_output=True)`.

To keep hold of a service instead, use `sb.start(...)` and read from the returned
process; for services you always want running, start them from a template start
command.

That last option is the durable one. Every exec child runs inside the
guest-agent's own systemd cgroup, so a guest-agent restart kills it, and `nohup`
does not change that. Pause and resume restore VM memory, so a backgrounded
process does survive a pause with the same PID — which makes an ad-hoc service
look more durable than it is. Anything load-bearing belongs in a template start
command with a readiness probe.

Process `cwd` values follow the guest contract: relative paths are normalized
under the sandbox guest workdir (`/home/tenki` by default), absolute paths are
used unchanged, and missing or non-directory targets fail before the process
starts.

`cwd` sets the spawned process's directory. A login shell (`bash -lc`) sources
the guest's startup files first, so a `cd` in `~/.bashrc` or `~/.profile` runs
before your command and wins over `cwd`; use `bash -c` when the directory must
hold.

## Upload reliability

On supported sandboxes, `fs.upload`, `fs.write_stream`, and `fs.write_bytes` above 32 MiB
retry interrupted parts within the same upload. This applies to default-user writes that
replace the file. The sandbox publishes the file once all parts arrive.

The client defaults are `upload_idle_timeout=30` (seconds) and `upload_retries=2` on `Client` or `AsyncClient`.
Retries wait 0.5 s, then twice as long each time, up to 5 s. Set retries to zero to disable automatic retries. An upload that stops making progress
while it sends data or waits for the sandbox raises `UploadStalledError`; time spent waiting for your next
chunk from the source iterator does not count. If the session reaches its lifetime during the upload,
the SDK reports `UploadSessionExpiredError`. Uploads do not extend the session lifetime.
While the SDK waits for the sandbox to acknowledge data it has sent, the idle timeout also
allows for the size of that data, so a slow connection does not count as a stall.

## Sandbox lifetime

Long-lived sandboxes are a parameter choice at `create()`, not a separate API:

```python
sb = client.create(
    sticky=True,              # long-lived session: no automatic lifetime limit
    pause_retention=24 * 3600,# how long a paused session is kept resumable
)
```

- `pause_retention` must be positive and at most the workspace's pause
  retention limit, which is also the default when unset; a larger value is
  rejected with `InvalidArgument`.
- `max_duration` caps total lifetime; `sb.extend(seconds)` pushes the deadline
  (`sb.info.timeout_at`) while running.
- Without `max_duration`, a session times out 30 minutes after creation;
  activity does not extend it. `max_duration` at create, or
  `update(sticky=False, max_duration=...)`, is capped at 24 hours and returns
  `MAX_DURATION_CAPPED`. One `sb.extend()` call adds at most 24 hours; a longer
  request is truncated without a warning. `sb.extend()` can be called
  repeatedly; total lifetime is not capped.
- At timeout, a used session is paused and kept for its pause retention; a
  never-used or tailnet-attached session is terminated.
- `sticky=True` runs the session until it is terminated, for keep-warm use
  cases. It discards `max_duration`. Manual pause and resume do not clear
  sticky.
- `idle_timeout_minutes` is deprecated and ignored: sandboxes do not auto-pause
  on idle. Use `max_duration`, or `sb.pause()` to pause explicitly.
- `client.list(sticky=True)` filters for long-lived sessions in the API key's Workspace.

When the service discards a create option, `sb.warnings` retains the structured
warning. By default, `Client` and `AsyncClient` emit a `SandboxWarningNotification`.
Pass `warning_handler` to route warnings through your logger, or pass `None` to
suppress emission while still reading `sb.warnings`:

```python
import logging

from luxor_ai import Client, SandboxWarningCode

logger = logging.getLogger(__name__)
client = Client(warning_handler=lambda warning: logger.warning(warning.message))
sb = client.create(sticky=True, max_duration=8 * 3600)
assert sb.warnings[0].code == SandboxWarningCode.STICKY_OVERRIDES_MAX_DURATION
```

## Snapshotting a sandbox

`sb.snapshot()` snapshots a running sandbox and returns the snapshot once it is `READY`.
`timeout` (300 seconds by default) bounds the wait: when it passes, `SnapshotWaitTimeoutError` is raised and the snapshot keeps being created.
`wait=False` makes one synchronous create call instead of polling. That call also returns once the snapshot is `READY`, and `timeout` does not bound it.
`AsyncSandbox.snapshot()` takes the same arguments.

```python
snapshot = sb.snapshot(name="after-setup")
restored = client.create(snapshot_id=snapshot.id)
```

To return as soon as the create is accepted, while the snapshot is still `CREATING`, call `client.snapshots.create_async(sb.id)`.
A capture that fails after that point is reported by the wait, as `SnapshotFailedError`, and not by `create_async`.
`client.snapshots.wait_ready(snapshot.id)` returns once the snapshot is `READY` and can be restored.
`client.snapshots.wait_durable(snapshot.id)` returns later, once its upload is `DURABLE`.

## Forking a sandbox

`sb.fork()` snapshots a running sandbox and starts new sandboxes that continue from its memory and disk while the source keeps running.
Each child inherits the source's size, network policy, lifetime settings and tags, and carries `fork_of_session_id` and `fork_snapshot_id` metadata.
`count` accepts 1 to 10 and defaults to 1.
Children are named `<name_prefix>-1` to `<name_prefix>-N`, and an unset prefix derives one from the source name.
`wait=True` returns once every child is `RUNNING`.
`AsyncSandbox.fork()` takes the same arguments.

```python
from luxor_ai import ForkFailedError

try:
    children = sb.fork(count=3, name_prefix="trial", wait=True)
except ForkFailedError as err:
    # err.sandboxes were created before the failure and keep running.
    print(err.snapshot_id, [child.id for child in err.sandboxes], err.cause)
    raise
```

The fork snapshot is a regular snapshot that counts toward snapshot storage.
A sandbox with attached volumes cannot be forked, because the children would need the source's volume images and only the source can use them.
Detach the volumes first.
Delete it once every sandbox started from it has terminated.

## SSH

For tools that speak SSH (paramiko, scp, IDE remote dev), the SDK can mint a
short-lived OpenSSH user certificate for your session and open a transport to
the sandbox SSH gateway. No keys are provisioned into the guest; the engine
signs your local public key and the gateway verifies the certificate.

Requires `pip install websocket-client paramiko` (websocket-client for the
transport, paramiko if you want a client in-process).

```python
import subprocess
import paramiko

# 1. local keypair (any OpenSSH key works; ed25519 shown)
subprocess.run(["ssh-keygen", "-t", "ed25519", "-N", "", "-q", "-f", "id_tenki"], check=True)

# 2. engine signs a short-lived user cert for this sandbox
cert = sb.issue_ssh_cert(open("id_tenki.pub").read(), ttl=600)
open("id_tenki-cert.pub", "w").write(cert.ssh_cert)

# 3. open the gateway transport and run a paramiko session over it
pkey = paramiko.Ed25519Key.from_private_key_file("id_tenki")
pkey.load_certificate("id_tenki-cert.pub")

transport = paramiko.Transport(sb.ssh())  # WebSocket-backed socket
transport.connect(username="tenki", pkey=pkey)
session = transport.open_session()
session.exec_command("echo hello-over-ssh")
print(session.makefile().read().decode())
transport.close()
```

Notes:

- `sb.ssh()` / `client.ssh(session_id)` discover an active gateway and return
  `SSHConn`, an `io.RawIOBase` socket usable anywhere paramiko accepts one.
- The SSH username is `tenki`.
- `LUXOR_SANDBOX_GATEWAY_URL` (or `TENKI_SANDBOX_GATEWAY_URL`) overrides the gateway WebSocket URL (it is
  otherwise derived from the API endpoint).
- Certificate RPCs use the Connect protocol over HTTPS (same as the Go SDK and
  the `luxor` CLI), so they work through standard HTTP load balancers.
- `sb.update_ssh_authorized_keys([...])` additionally plants long-lived public
  keys in the guest's `authorized_keys` if you prefer key-based auth for the
  in-guest sshd.

## Disk space

The root disk defaults to 5 GiB and holds the base image as well as your work, so a fresh
sandbox already reports around 56% used. It is fixed at create time and cannot be grown in
place — pass `disk_size_gb` (5–100) to `create` if you need more. Budget for it before a
large install.

Every `CommandResult` carries `disk`, and `check=True` folds a full disk into the raised
`CommandFailedError`. `result.disk.exhausted` reports whether the sandbox
ran out of space at any point during the command — check it even when the command exited 0,
since npm reports `ENOSPC` as a warning and still exits successfully with a broken install.

## Resource APIs

```python
from luxor_ai import Client, GiB

client = Client()

volume = client.volumes.create(
    name="cache",
    size_bytes=10 * GiB,
)

preview = client.preview_urls.create(
    slug="demo",
    session_id=sb.id,
    port=3000,
)
```

## Usage and limits

```python
usage = client.get_usage()
vcpus = next((limit for limit in usage if limit.key == "max_concurrent_vcpus"), None)
if vcpus and vcpus.max is not None:
    print(f"{vcpus.current} of {vcpus.max} vCPUs in use")
```

Concurrent compute is reported as `max_concurrent_vcpus` (a count) and `max_concurrent_memory` (bytes) when the
Workspace has those limits. `max_concurrent_jobs` is still returned for older clients; prefer the compute entries.

## Default base

The server picks the base of a sandbox or template that names none from the workspace's policy:
`get_base_image_defaults()` returns what it resolves to, including the guest user and home directory.

```python
defaults = client.get_base_image_defaults()  # "" uses the API key's workspace
# defaults.base_image_version is "v1" or "v2"; defaults.warnings carries the server's notices
```

A workspace on base v2 still accepts an explicit base v1 request, and a template on a base v1 parent keeps that
base; once base v2 is live they can carry a deprecation warning.

## Registry

Delete an untagged, non-latest, unshared registry version by image and snapshot
ID:

```python
result = client.registry.delete_version(
    "11111111-1111-1111-1111-111111111111",
    "55555555-5555-5555-5555-555555555555",
)
```

## Templates (typed builder)

`TemplateSpec` is an immutable typed recipe (every builder call returns a new
value). Builds freeze the normalized spec + `spec_hash` server-side and return
a private digest-addressed `Image`, the normal sandbox launch source.

```python
from luxor_ai import Client, TemplateSpec

client = Client()

spec = (
    TemplateSpec()                     # the workspace's default base; or .from_base_image(...) / .from_template(...) / .from_snapshot(...)
    .with_git_context("https://github.com/acme/node-api", "main")
    .run("npm ci", name="Install dependencies")
    .runtime_env({"NODE_ENV": "production"})
    .start(["npm", "start"], ready_when=[{"http": "http://localhost:3000/health"}])
)
spec.validate()  # aggregate local validation; server stays authoritative

template = client.templates.create(name="node-api", spec=spec)

build = client.templates.build(
    template,                          # resource objects in, IDs as fallback
    build_secrets={"GITHUB_TOKEN": token},  # explicit request-time values
    wait_for_completion=True,
    on_event=lambda e: print(e),       # one ordered log/progress handler
)

sb = client.create(image=build.image, wait_for_runtime=True)
```

Templates use the workspace's default base unless `.from_base_image(...)` is set: `TemplateSpec()` sends no `specVersion` and no base, and the server fills in both. `.from_base_image("v2")` asks for base v2; the server picks its image and spec version and decides which bases the workspace may use. Leave `workdir` unset to get the base's default checkout directory for a Git context. With `.from_base_image(...)`, leave `specVersion` unset. A child of a template or snapshot takes its parent's spec version.

`wait_build(build_id)` reconnects to an existing build (ordered, deduplicated
events). Local interruption (Ctrl-C or `cancel_event`) stops observation only;
`client.templates.cancel_build(build)` cancels remotely. Waited failures raise
`TemplateBuildFailedError` carrying the final redacted build; runtime waits
raise `TemplateRuntimeFailedError` without terminating the running sandbox.
Strict authored JSON import/export: `spec.to_json()` / `TemplateSpec.from_json(text)`.
Checkout `mode` uses `"contents"` or `"directory"`; runtime `runAt`,
`restartPolicy`, and `snapshotMode` use short values such as `"build"`,
`"on-failure"`, and `"memory"`. Full protobuf enum names remain accepted;
unknown fields and enum values are rejected.
See `examples/template_builder.py` for the full filesystem/memory workflow.

### Local build context

Without `with_git_context`, `copy` sources are read from the current directory.
`with_local_context(LocalContext(dir=..., paths=..., ignore=...))` picks another
directory, and only the copied paths are uploaded, minus anything matched by the
directory's `.dockerignore`, `.luxorignore` or `ignore` rules. A workspace reuses an uploaded archive by its SHA-256 digest. Different SDKs can produce different archives for the same files and upload them separately.
The directory may itself be a symlink, but symlinks in it that lead outside are refused.
`client.templates.upload_context(...)` uploads
ahead of time and `with_uploaded_context(sha256)` reuses the result.

```python
spec = TemplateSpec().from_container_image("node:22").copy("./app", "/app")
template = client.templates.create(name="node-app", spec=spec)
```

### Container images

`from_container_image(ref, platform=None, user=None, env=None, credential=None)` bases a template on a
public OCI image such as `ubuntu:24.04` or `python:3.12-slim` (`from_image`
keeps selecting a Luxor image). Only `linux/amd64` is supported. Steps, exec
and the start command run as the image's `USER` (or `user`) with its `ENV` and
`WORKDIR`; `env` adds variables to that environment, like a Dockerfile `ENV`
(`runtime_env` reaches only the start command). `start_from_image()` runs its
`ENTRYPOINT` and `CMD`. A Git context is optional.

`credential` selects the registry credential for a private image. If you specify one, the build fails when the registry rejects it.
Without an explicit selection, Luxor tries the workspace's only matching credential when resolving the image. If the registry rejects it, Luxor retries anonymously and records a warning.
When several credentials match, Luxor tries an anonymous pull. If the registry denies access, Luxor reports `IMAGE_REGISTRY_CREDENTIAL_AMBIGUOUS`. Check the repository name as well as the credential. Some registries also deny access to missing repositories.
The builder uses the credential selected during resolution. If it is later deleted or rejected, the build fails.

```python
from luxor_ai import ContainerImageError, TemplateSpec

spec = TemplateSpec().from_container_image("ubuntu:24.04").run(
    "apt-get update && apt-get install -y curl"
)
template = client.templates.create(name="ubuntu-curl", spec=spec)

try:
    build = client.templates.build(template, wait_for_completion=True)
except ContainerImageError as err:  # e.g. ContainerImagePullFailedError, err.code == "IMAGE_NOT_FOUND"
    raise
print(build.provenance.container_image_digest)  # sha256:... the tag resolved to
sb = client.create(image=build.image)
print(sb.exec("cat", "/etc/os-release").stdout)
```

Container image failures subclass `TemplateBuildFailedError` and carry the
server's `code`: `ContainerImageUnsupportedError` (no shell, not linux/amd64,
unsupported manifest or layer), `ContainerImageTooLargeError` (over the image
size limit or the template disk) and `ContainerImagePullFailedError` (not found,
unauthorized, blocked registry, digest mismatch). `build` is set when the build
had started; a registry outage raises the retryable `UnavailableError`.

### Dockerfiles

If the Dockerfile cannot be read, `from_dockerfile` raises `TemplateSpecValidationError` before the spec is submitted.

`from_dockerfile(path_or_content, context=None, build_args=None, credential=None)` builds a
template from a single-stage Dockerfile, given as a path or as its text. `FROM`
becomes the container image base; `RUN`, `COPY`, `ADD` and `WORKDIR` run in
order with the `USER`, `ENV` and `SHELL` in effect at their line; `CMD` or
`ENTRYPOINT` becomes the start command. When the Dockerfile has `COPY` or `ADD`,
`context` (default: the Dockerfile's directory) is uploaded honouring
`.dockerignore`. `build_args` set `ARG` values and are stored with the template,
so pass secrets as `build_secrets`, which `RUN` sees as environment variables.
`credential` names the registry credential to pull a private `FROM` image
with, as for `from_container_image`.
Instructions that cannot be translated (multi-stage builds, `ADD <url>`,
`ONBUILD`, `HEALTHCHECK`, `RUN --mount`) are rejected with their line number;
`EXPOSE`, `LABEL`, `VOLUME` and `STOPSIGNAL` are ignored with a warning.

JSON preserves the Dockerfile text and any uploaded archive digest. Local paths stay on this machine. After importing a spec that uses `COPY` or `ADD`, use `with_local_context` to select a directory or `with_uploaded_context` to attach an archive if the spec has no digest.

```python
spec = TemplateSpec().from_dockerfile("./Dockerfile", build_args={"NODE_VERSION": "22"})
template = client.templates.create(name="web", spec=spec)
client.templates.build(template, build_secrets={"NPM_TOKEN": token}, wait_for_completion=True)
```

## Workspace secrets

Workspace clients manage secrets independently of sandbox Sessions:

```python
from luxor_ai import WorkspaceClient

with WorkspaceClient(workspace_id=workspace_id) as workspace:
    secret = workspace.secrets.create(
        "TOKEN", value_bytes,
        description="Deploy token",
        request_id=request_id,
    )
```

`AsyncWorkspaceClient` has the same methods and arguments. Use `async with`
and await each operation. Authentication uses `LUXOR_AUTH_TOKEN` or `LUXOR_API_KEY`
(`TENKI_AUTH_TOKEN` and `TENKI_API_KEY` are still accepted). Set `base_url` or
`LUXOR_CLOUD_API_URL` (or `TENKI_CLOUD_API_URL`) to override the cloud API endpoint
independently of sandbox configuration. Set `workspace_id` once on the client. An omitted or empty workspace ID uses the authenticated
workspace key's scope; other callers must specify one.

`create`, `update`, `get`, `list`, `list_versions`, `revoke`, and `delete` return metadata only.
Values are `bytes`; `b""` creates an empty value. Update, revoke, and delete require
`expected_revision`. Update changes only what you pass, at least one of `value`, `active_version`,
`description`, or `availability`: a new value or an existing `active_version` becomes active and restores a
revoked secret, while description and availability changes don't. `description=""` clears it.
Revoking without `version` revokes every version. Revoking the active version revokes the secret
until a new value or an unrevoked version is made active.

`create("TOKEN", value_bytes, repository="acme/api")` creates a secret that only Luxor CI jobs in
that repository receive, replacing a workspace secret with the same name. The repository must be
connected to the workspace; `list_repositories` pages through the connected repositories and can
filter them with `search`. `update` moves a secret with `availability="workspace"`, or with
`availability="repository"` and a `repository`; `list` filters by the same `availability` and `repository`.
`repository` is `None` on workspace secrets. Managed runtimes and secret policies use workspace
secrets only.

Mutations generate a request ID when none is supplied. For retries after an
uncertain result, supply and reuse the same request ID and identical arguments.
The SDK does not retry mutations automatically. `WorkspaceSecretError.code`
preserves the RPC status, including revision conflicts.

Managed runtimes reference workspace secret names, without accepting their values:

```python
runtime = TemplateSpec().start("npm start", secret_env={"API_TOKEN": "app-token"})
sandbox = client.create(
    image="team/base:v1",
    direct_runtime=runtime,
    secret_overrides={"app-token": "development-token"},
)
```

`start` with an argument list and `process_compose` also support `secret_env` in
stored templates. Async clients accept the same options. Names resolve in the
launching workspace. `direct_runtime` accepts a runtime-only spec and starts at
boot; use create options for image and resources. Secret targets cannot also
appear in ordinary runtime/session env. Session info and snapshot metadata expose
the read-only `has_runtime_secrets` marker.

`variable_env` maps targets to workspace variables of the launching workspace the
same way, for example `{"API_BASE_URL": "PROD_API_BASE_URL"}`. Variable values are
not secret, so keep sensitive values in `secret_env`. A target can come from only
one of the runtime env, the session env, `secret_env`, and `variable_env`.

## Workspace variables

`workspace.variables` manages workspace variables: plain-text configuration for Luxor CI jobs
(`${{ vars.NAME }}`) and sandboxes. It shares the client, authentication, and workspace scope with
`workspace.secrets`, and `AsyncWorkspaceClient` has the same methods:

```python
variable = workspace.variables.create(
    "API_URL", "https://api.acme.dev",
    repository="acme/web",
    description="Staging API",
)
workspace.variables.update(variable.id, value="https://api.acme.com")
```

`create`, `update`, `get`, `list`, and `delete` return the value, a `str` of up to 64 KiB that can be
empty or multiline, so keep credentials in secrets. `update`, `get`, and `delete` take the ID that
`create` and `list` return; a name cannot change. `update` changes only what you pass, at least one of
`value`, `description`, `availability`, or `repository`; `description=""` clears it. There are no versions or request
IDs: the last write wins, and a deleted variable cannot be restored. `repository`, `availability`, and
`list_repositories` work as they do for secrets. `WorkspaceVariableError.code` preserves the gRPC status,
for example `grpc.StatusCode.ALREADY_EXISTS` when the name is taken.

## Runtime secret files

Put `secrets://API_TOKEN` in any text file, regardless of filename or extension. Built templates capture unresolved source text from the guest image; direct launches supply content read on the caller. Values resolve from the launching workspace before managed startup.

```python
from pathlib import Path
from luxor_ai import TemplateSpec

# Built template: source is already inside the image.
spec = TemplateSpec().start("python3 /app/server.py", secret_files=[
    {"source": "/app/env.tpl-sandbox", "path": "/app/.env"},
])

# Direct launch: read on the caller and upload unresolved text.
session = client.create(
    image="my-template:latest",
    secret_files=[{"path": "/app/.env", "content": Path("env.tpl-sandbox").read_text(encoding="utf-8")}],
    secret_overrides={"API_TOKEN": "STAGING_API_TOKEN"},
)
```

The same options are available on async clients and sandbox helpers.

Rendering performs one literal pass, without YAML/JSON/dotenv escaping, environment expansion, or recursive substitution. A backslash before a marker escapes it. Authors must ensure the actual consumer accepts the result; do not shell-source rendered secret text. Use a raw reference for exact-byte credentials, including binary values.

Allowed destinations are under `/home/tenki/`, `/home/sandbox/`, `/workspace/`, or `/app/`. Files are private, owned by tenki, and replaced atomically. Duplicate destinations, unsafe paths, and missing references fail startup. Limits: 64 KiB per secret, 256 KiB per source/output file, 1 MiB total source/output, 32 files, and 64 references across environment and files.

Guest values remain frozen across retries, restart, and ordinary resume; replacement Sessions adopt updates. Escape a file marker as `\secrets://NAME` to preserve `secrets://NAME` for separately authorized outbound injection; the marker grants no authority by itself. See [the file delivery contract](../../../docs/sandbox-secret-files.md) for lifecycle and path details.

## Transparent HTTPS secrets

Create `API_TOKEN` through the workspace Secrets client, then save and select a request policy:

```python
from luxor_ai import SecretRequestRule

workspace_client.secrets.policies.create("example", [SecretRequestRule(
    origin="https://api.example.com", methods=["POST"], path_prefix="/v1/",
    header="Authorization", secrets=["API_TOKEN"],
)])
sandbox = client.create(secret_policies=["example"])
```

Sync and async clients support policy CRUD and selection. Use `secret_policies` in template `start` or `process_compose` for required policies.

Send `Authorization: Bearer secrets://API_TOKEN` from the sandbox. The reference uses the actual secret name. No alias or injection override is required. Rules can instead select a `queryParameter` or `jsonPointer`, with one location per rule and one or more names in `secrets`.

Policies belong to a workspace and apply only to sessions that select them. Template-required names resolve in the launching workspace; explicit selections add to them. Policy edits and deletion affect subsequent requests on attached sessions. Rotation uses the active value, and revoked or deleted secrets are denied. Deleting and recreating a name does not retarget existing bindings.

Every referenced location must match a selected policy before the request is forwarded. Existing egress rules still apply. An unavailable resolver fails closed. Ordinary values and absent fields remain unchanged.

HTTPS interception requires a capable node and guest trust in the managed CA. Permit only trusted origins and paths: an upstream that echoes credentials can expose a value to the guest. See the [workspace secrets guide](../../../docs/src/product/workspace-secrets.md) for location limits and lifecycle behavior.

## Session injection credentials

This feature is gated per workspace (`sandbox-session-credentials`); it defaults to off.
Use credential create explicitly, even with an empty list, to bind session ownership atomically.
Ordinary create and the existing GitHub token option keep their current behavior. There is no
fallback to guest environment variables or to ordinary create if the RPC is unavailable.

Rules specify an origin, methods, path prefix, and destination header. Values are bytes;
returned metadata contains only credential ID, name, revision, and revoked status. Keep the
returned revision for conditional updates: omitted means unconditional, zero means create-only,
and a positive revision means compare-and-set. Revoke accepts the same revision presence.

The guest sends `secrets://NAME` in the configured header. For git, store the **base64-encoded
bytes of `user:token`** and configure the guest header as `Authorization: Basic secrets://GIT`.
The proxy replaces the marker with the pre-encoded value; it does not decode Basic credentials.
The examples below assume `gitCredentialBytes` (Python: `git_credential_bytes`) already contains
that base64 text, obtained outside the guest.

```python
from luxor_ai import InjectionCredentialInput, InjectionRule

input = InjectionCredentialInput("GIT", git_credential_bytes, [
    InjectionRule("https://github.com", ["GET", "POST"], "/your-org/your-repo.git", "Authorization"),
])
session, credentials = client.create_with_injection_credentials([input], name="review")
updated = session.set_injection_credential(input, credentials[0].revision)
session.revoke_injection_credential("GIT", updated.revision)
```

Pass `None` (or omit the argument), `0`, or a positive integer for the three revision states.
Create accepts the existing keyword options and uses the normal readiness wait and partial-result
errors. `WaitReadyFailedError.sandbox` holds the admitted handle; a
`TemplateRuntimeFailedError.sandbox` holds the existing sandbox information for cleanup by ID.
On credential creates, these errors also have a `credentials` attribute containing returned metadata,
including revisions after a readiness failure. Template runtime failure details do not include
credential metadata, so that attribute is empty for those failures.
`AsyncClient` and `AsyncSandbox` expose the same operations with `await`.

## GitHub token injection (opt-in)

```python
session = client.create(github_token=token, github_token_injection=True)
session.rotate_github_token(replacement_token)
# AsyncClient / AsyncSandbox use the same options and awaited methods.
```

The option defaults to false: absent or false preserves the existing raw `GH_TOKEN` and
`GIT_TOKEN` environment behavior. Opting in requires the workspace feature
`sandbox-session-credentials` and nodes supporting HTTPS interception. All of the
session's HTTPS traffic is intercepted, including traffic to unrelated hosts; clients
must trust the guest CA and be compatible with the interceptor. Unsupported servers,
disabled features, or unavailable capable nodes fail creation without falling back to
raw tokens. RPC error status is preserved through the SDK's existing redacted errors.

The guest sees `GH_TOKEN=secrets://SDK_GITHUB_API` and the same `GIT_TOKEN` value.
The SDK stores a raw API credential named `SDK_GITHUB_API` and a pre-encoded Git
credential named `SDK_GITHUB_GIT`. Neither actual value is placed in the guest environment.
`gh` uses the API placeholder; SDK Git helpers and direct `git clone`, `git fetch`,
and `git push` inherit `GIT_CONFIG_*` session environment settings for
`Authorization: Basic secrets://SDK_GITHUB_GIT`, HTTP/1.1, an empty credential helper,
and disabled redirects, scoped to `https://github.com/`. Do not override those settings
or use `gh auth setup-git` / `gh auth login` to replace this configuration. Processes
that discard the session environment must supply the same Git settings themselves.

Only github.com is supported; a non-default `GH_HOST` is rejected. No token is granted
to Enterprise, redirects, LFS storage hosts, or other hosts. Repositories are selected
by Git helpers after creation, so credential rules are host-scoped: API methods
GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS at `https://api.github.com/`, and GET/POST at
`https://github.com/`. The current injection selector only supports path prefixes, so
it cannot restrict an unknown repository to the `info/refs`, `git-upload-pack`, and
`git-receive-pack` suffixes. The Git rule covers those endpoints but also other paths
on that host. Use explicit injection credentials with repository path prefixes if
narrower scope is required.

A nonempty token is required. Caller-supplied `GIT_CONFIG*` environment entries are
rejected to prevent ambiguous authentication. Create-time `cloneRepoUrl` (Go
`WithCloneRepo`, Python `clone_repo_url`) is rejected with this option because older
node-side cloning embeds the token in a URL; call the SDK Git clone helper after
creation instead. The option does not rewrite credentials independently supplied in
other environment variables, URLs, setup scripts, or template secrets.

Rotation is for sessions created with this opt-in. It updates API then Git credentials
using two audited RPCs and does not change the guest environment. The updates are not
atomic: on failure, the first may already have succeeded. Retry the method with the
same replacement token to update both; no automatic retry or environment fallback occurs.
Keep the `SDK_GITHUB_API` and `SDK_GITHUB_GIT` names reserved when combining this option
with explicit injection credentials.

## Managed tailnet DNS

Set `TailnetAttachment(accept_dns=True, ...)` to resolve short MagicDNS names through the attachment.
This requires a guest with the unchanged Luxor systemd-resolved configuration.
Omitting the option preserves existing DNS behavior; explicit `false` disables managed short-name search.
Managed DNS must be enabled for your workspace.
