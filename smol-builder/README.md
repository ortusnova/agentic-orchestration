# smol-builder

`smol-builder` turns a project's development stack into a smolvm pack. A machine created from the pack has every toolchain the project's agents need.

A project declares its stack in `smol-builder.toml` at the root of its repository. The stack is a shared base, plus language layers from a pinned library, plus one optional layer of the project's own. `smol-builder` builds that chain with podman or docker, then packs the image with smolvm.

It is one static Go binary (no CGo). The layer library is embedded in it.

## Requirements

- podman or docker. podman is used when both are installed.
- smolvm 1.32.4 or later, on a host where it can run machines (KVM on Linux).
- Go 1.26.1 or later, to build `smol-builder` itself.

`smol-builder` fails with an error naming the missing program when it cannot find a container engine or `smolvm` on `PATH`.

## Install

```sh
make build                      # writes bin/smol-builder
go install ./cmd/smol-builder   # or install it into $GOBIN
```

## The stack file

`smol-builder.toml` has two keys:

```toml
layers = ["go", "node"]                # library layers; may be empty
project_layer = "ci/agent.Dockerfile"  # optional; relative to the repository root
```

- `layers` lists names from the layer library. `base` is always applied and cannot be listed.
- `project_layer` is the path of a Dockerfile in the repository. Its build context is the directory that holds it.

`smol-builder` rejects the file, with an error that names the offending entry, when it has:

- a key other than `layers` and `project_layer`;
- a layer that is not in the library, or a layer listed twice;
- a `project_layer` that leaves the repository: an absolute path, a `..` path, or a symlink that resolves outside it;
- a `project_layer` that does not exist or is not a regular file;
- a `project_layer` whose first two instructions are not `ARG BASE` and `FROM ${BASE}`. Comments, blank lines, and parser directives before them are allowed. So is a stage name: `FROM ${BASE} AS dev`.

### Layer order

The chain is always: `base`, then the listed library layers in sorted order, then the project layer. The listing order does not matter: `["node", "go"]` and `["go", "node"]` build the same image.

Sorting is safe because every library layer is independent. Each layer installs into its own prefix and changes the environment only by extending variables such as `PATH`.

## The layer library

The library ships inside the binary (`layers/`). `--layers <dir>` selects another library: a directory with one subdirectory per layer, each holding a `Dockerfile`, and a `base` layer among them.

Every input is pinned. Base images are pinned by digest. Every download is pinned by version and SHA-256, and checked before use, so a tampered download fails the build of that layer.

Every pin is the latest stable release of its project: for Node, the newest LTS release; for the base image, the current linux/amd64 digest of its tag. The downloads are the linux/amd64 builds. `make check-latest` fails when a pin falls behind (see [Development](#development)).

| Layer | Provides | Pins |
|---|---|---|
| `base` | Debian trixie-slim; `git`, a C toolchain (`build-essential`, `pkg-config`, `make`), `curl`, `jq`, `ripgrep`, `xz-utils`, `procps`, `socat` (which carries `worker-daemon`'s Unix-socket forwarders into a VM); opencode with a policy-only config; `WORKDIR /workspace` | `debian:trixie-slim@sha256:1e1a22175fbf1b32157ddaf0219e1db4e5401fab2b94ed285add64d18587cd2d`; opencode 2.2.5, SHA-256 `09f44302c10fd036912f59c81fd1aef5df45dd06f649197f9dfc9bbe2a79614e` |
| `go` | Go in `/usr/local/go`, `GOPATH=/root/go` | Go 1.27.3, SHA-256 `65efbc80fdc1fa2cd2631cad5b481777a68e8725f34e89f50fc6ac714e379b40` |
| `node` | Node.js LTS and npm in `/opt/node` | Node 26.13.0, SHA-256 `d28a96af6c38596f6d9d97c0ee531c13d238d757742387d1928de822d959e997` |
| `python` | uv and CPython in `/opt/uv-python` | uv 0.13.6, SHA-256 `f29c3e94ffabd7e6f3ba521dba169a9b7ec12100bf3257087f0f24f6123f3645`; CPython 3.15.2, checked by uv against its own pinned hashes |
| `rust` | rustup and a minimal Rust toolchain with clippy and rustfmt in `/usr/local/cargo` | rustup 1.29.2, SHA-256 `5be191e8c70a5007074254cb74d78dbfdd25cd5a61c27de7b8e5410122ec24f4`; toolchain 1.99.1 |

The `base` layer's Debian packages come from the mirrors at build time. apt checks their signatures, but their versions are not pinned.

No layer holds a credential, a token, or an API key, and the `base` layer stays harness-agnostic (running as non-root UID/GID 1000 for `k8s-sandbox` PodSecurity `restricted` parity). Credentials are bound to a machine when it is created, never baked into a pack.

Each layer appends its name to `AO_STACK_LAYERS`. In a machine built from `layers = ["go", "node"]` it is `base+go+node`.

### Writing a library layer

A library layer other than `base` starts like a project layer, so it can go on top of any chain:

```dockerfile
ARG BASE
FROM ${BASE}
# Download with a pinned version, check the SHA-256, install into its own prefix.
ENV PATH=/opt/<tool>/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+<name>
```

## A project layer

`examples/go-libpq` is a repository that needs Go and the PostgreSQL client headers. Its `smol-builder.toml`:

```toml
layers = ["go"]
project_layer = "ci/agent.Dockerfile"
```

Its `ci/agent.Dockerfile`:

```dockerfile
ARG BASE
FROM ${BASE}

# The project's own system packages, applied on top of every library layer.
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends libpq-dev \
 && rm -rf /var/lib/apt/lists/*
```

`smol-builder` passes the previous step's image as `--build-arg BASE=<tag>`. The build context is `ci/`, so a `COPY` in this Dockerfile reads files from `ci/`. Keep the project layer in a small directory: every file in its build context is hashed for each build (`.git` is skipped).

## Building a pack

```sh
smol-builder build --repo <dir> --output <file>.smolmachine [--layers <dir>]
```

From a checkout of this repository:

```sh
make build
mkdir -p out
bin/smol-builder build --repo examples/go-libpq --output out/go-libpq.smolmachine > out/report.json
jq . out/report.json
sha256sum out/go-libpq.smolmachine
```

Create a machine from the pack and check the stack:

```sh
smolvm machine create --name sb-demo --from out/go-libpq.smolmachine --label smol-builder-example=1
smolvm machine start --name sb-demo
smolvm machine exec --name sb-demo -- sh -c 'go version && dpkg -s libpq-dev | grep Status && echo "$AO_STACK_LAYERS" && pwd'
smolvm machine delete --name sb-demo -f
```

The exec prints the Go version, `Status: install ok installed`, `base+go`, and `/workspace`. The project layer does not change `AO_STACK_LAYERS` unless its Dockerfile does.

### What a build does

1. Reads and validates `<repo>/smol-builder.toml`, and removes the temporary directories an earlier, interrupted build left (see below).
2. Resolves the chain and tags each step `localhost/smol-builder/chain:<hash>`. The hash covers the previous step's hash, the layer's name, and every file in its build context: relative paths, contents, and the executable bit.
3. Builds each step whose tag the engine does not have yet. A step that exists is reused, so a pack with `["go", "node"]` built after one with `["go"]` builds only `node`.
4. Saves the last image as an archive and reads its `Env` and `WorkingDir`.
5. Deletes the builder machines earlier builds left behind (see below), then creates a builder machine from the archive, with that `Env` and `WorkingDir` passed as `-e` and `-w`, then starts and stops it.
6. Runs `smolvm pack create --from-vm` into a temporary directory in the output's directory, `.<output name>.<random>.tmp`.
7. Deletes the builder machine.
8. Renames the pack onto the output path.

The output is replaced atomically. When a build fails, the file at the output path is left unchanged, and the temporary files are removed.

The builder machine is named `smol-builder-<hash>-<random>` and labelled `smol-builder=1`. It is deleted on every path, including a failed build and an interrupt (SIGINT or SIGTERM). If deleting it fails, the build fails and the error names the machine.

### Leftovers of an interrupted build

A build that is killed (SIGKILL, a crash) or that the host's restart stops cannot clean up, so the next build does it. Each builder machine also carries labels naming its build: `smol-builder.pid` (the process ID), `smol-builder.start` (the process's start time, so a reused process ID is not taken for the build), and `smol-builder.boot` (the host's boot ID from `/proc/sys/kernel/random/boot_id`). Before it creates its own machine, a build deletes every `smol-builder=1` machine whose boot ID is not the current one, or whose process no longer runs. It fails, naming the machine, when such a delete fails.

It never deletes:

- a machine whose build still runs, such as a second build running at the same time;
- a machine without the `smol-builder=1` label;
- a `smol-builder=1` machine without `smol-builder.pid`. Only a smol-builder older than this one makes those, and its build may still run. The build logs each one it keeps; delete it with `smolvm machine delete --name <name> -f` once no older build runs.

The temporary directories work the same way. The work directory (`$TMPDIR/smol-builder-*`, which holds the image archive) and the pack directory beside the output each hold a `.smol-builder-owner` file with the same three values. A build removes those its predecessors left, and leaves alone a directory without that file.

On Linux every check is available. On macOS smol-builder reads neither a boot ID nor a start time, so a machine or directory is left behind only when no process has its process ID; a reused ID keeps it, never the other way round. On Windows smol-builder cannot tell, and deletes none.

### The report

On success, `smol-builder` prints one JSON object to standard output. Diagnostics, including the engine's build output, go to standard error.

```json
{
  "layers": ["base", "go", "project"],
  "image": "localhost/smol-builder/chain:0123456789abcdef",
  "reused": ["base", "go"],
  "pack": "/abs/path/out/go-libpq.smolmachine",
  "pack_sha256": "<sha256 of the pack file>",
  "pack_bytes": 292742922,
  "timings": {
    "layers": {"base": 0, "go": 0, "project": 21.4},
    "save": 4.7,
    "builder": 6.4,
    "pack": 7.1,
    "total": 40.2
  }
}
```

| Field | Meaning |
|---|---|
| `layers` | The applied steps, in order: `base`, the library layers, then `project` when there is a project layer |
| `image` | The last step's image tag |
| `reused` | Steps that already existed in the engine and were not rebuilt |
| `pack` | The output path, made absolute |
| `pack_sha256`, `pack_bytes` | The pack file's SHA-256 and size |
| `timings` | Seconds per step: each layer's build (0 when reused), `save` (archive and inspect), `builder` (create, start, stop), `pack`, and `total` |

The exit status is 0 on success, 1 when the build fails, and 2 on a usage error.

## Gotchas (smolvm 1.32.4)

The builder machine and `--from-vm` route was designed on smolvm 1.26.1, and the first two items were measured there; they explain why `smol-builder` works the way it does. On 1.32.4 the build, the two-file output, the pack cache, and `pack prune` were checked again.

- **`pack create --from-vm` drops the image's `ENV` and `WORKDIR`.** It keeps the builder machine's own `-e` and `-w`, so `smol-builder` passes the image config through as flags. Without that, `PATH` loses every toolchain and the working directory is `/`.
- **`pack create --image` took only registry references on 1.26.1.** It refused a local archive, so `smol-builder` goes through a builder machine and `--from-vm` instead. On 1.32.4 it also accepts a `docker save` archive, and a pack made that way keeps the image's `ENV` and `WORKDIR`; `smol-builder` does not use that route yet.
- **`pack create -o STEM` writes two files:** `STEM.smolmachine`, the pack, and `STEM`, a launcher executable of about 50 MB. `smol-builder` keeps only the pack. Give the output a `.smolmachine` name.
- **Extracted packs are cached under `~/.cache/smolvm`.** The first `machine create --from` a new pack extracts it there, and the cache grows by hundreds of MiB per pack. Clean it with `smolvm pack prune`:

  ```sh
  smolvm pack prune --dry-run   # list what would go
  smolvm pack prune --keep 5    # keep at most 5 unused entries
  ```

- **Packs are not byte-reproducible.** Packing the same image twice gives files with different SHA-256s. `pack_sha256` identifies one pack file; the `image` tag identifies the stack.
- **Images stay in the engine.** Every chain step remains tagged under `localhost/smol-builder/chain`, so later builds can reuse it. Remove old ones with `podman image prune` or `podman rmi`.
- **The archive is written to the system temporary directory** (`$TMPDIR`, else `/tmp`). A stack with every layer makes an archive of about 2 GB.

## Development

```sh
make test    # unit tests with the race detector
make lint    # golangci-lint
make build   # static binary, CGO_ENABLED=0
make check-latest   # compare every pin and Go module with its latest stable release
SMOL_BUILDER_SMOLVM_TEST=1 go test -count=1 -run TestIntegration -v ./internal/build/
```

The integration test needs podman and smolvm. It builds `layers = ["go"]`, creates a machine from the pack, and checks that `go` resolves through `PATH` and the working directory is `/workspace`. It then forces two failures and checks that the previous pack is unchanged and no builder machine remains. A second test kills a build with SIGKILL once its builder machine exists, and checks that the next build deletes that machine and the killed build's work and pack directories. Without `SMOL_BUILDER_SMOLVM_TEST=1` both are skipped.

`make check-latest` sets `SMOL_BUILDER_LATEST_TEST=1` and runs the version tests. They read every pin from the layer Dockerfiles and fetch each dependency's latest stable release from its project: the Debian tag's current linux/amd64 digest from Docker Hub, opencode and uv from their GitHub releases (skipping prereleases and drafts), Go from `go.dev/dl`, Node's newest LTS from `nodejs.org/dist/index.json`, CPython's newest final release from python.org, rustup and Rust from their stable channels on `static.rust-lang.org`, and the Go modules from `go list -m -u all`. A test fails, naming the dependency, our version, and the latest one, when a pin is behind, and names the source when it cannot fetch or parse it. They need the network and use `GH_TOKEN` for GitHub when it is set; the target takes it from `gh auth token` otherwise. Without `SMOL_BUILDER_LATEST_TEST=1` they are skipped.
