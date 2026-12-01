## Update

An update to 0.1.2 with one bug fix. No exported function changed.

The client leaked memory on every call. It kept the types of its
in-flight calls in an environment with one binding per call id, and
`assign()`, `get0()` and `rm()` with a string name each install an R
symbol, which R never frees: about 170 bytes for every call, for the
life of the process. A long-running client making tens of calls a
second grew by gigabytes within days. The table is now one named list.
In a fresh process, 2000 calls grew R's node count by about 6000 with
0.1.2 and by 3 with this version.

The CRAN check results for 0.1.2 are OK on all 13 flavors, with no
additional issues.

## Test environments

- Ubuntu 24.04, R 4.6.1, gRPC 1.51.1 (local, `--as-cran`): real build
- GitHub Actions: Ubuntu (system gRPC), macOS (Homebrew gRPC), and
  Ubuntu without gRPC (stub build)
- win-builder, R-devel and R-release, linking Rtools' gRPC: Status OK
  on both

## R CMD check results

0 errors | 0 warnings | 1 note. The note is the Ubuntu toolchain's
`-mno-omit-leaf-frame-pointer`, which CRAN's own machines do not emit.

## macOS

Unchanged from 0.1.2: the macOS build machines have no gRPC C++
library, so the macOS binary is the stub build. The recipes I proposed
for gRPC, re2 and c-ares (https://github.com/R-macos/recipes/pull/93)
are still open.

## Downstream dependencies

One on CRAN: corteza 0.8.1, which suggests rgrpc. Its CRAN source
passes R CMD check against this version (Status: OK), and its gRPC
wire test passes.
