#!/usr/bin/env bash
set -euo pipefail

check() {
  if [ "$3" != "$2" ]; then
    echo "toolchain drift: $1 is '$3', expected '$2'" >&2
    exit 1
  fi
}

run() { opam exec -- "$@"; }
pkg() {
  opam exec -- opam list --color=never --installed --short --columns=version "$1" 2>/dev/null | head -n 1 || true
}
melange_version() {
  run melc --version | sed -n 's/^Melange \([^ ]*\).*/\1/p'
}

check opam 2.6.1 "$(opam --color=never --version)"
check ocamlc 5.5.2 "$(run ocamlc -version)"
check ocamlopt 5.5.2 "$(run ocamlopt -version)"
check dune 3.24.2 "$(run dune --version)"
check melange 7.0.1-55 "$(melange_version)"
check dune-package 3.24.2 "$(pkg dune)"
check melange-package 7.0.1-55 "$(pkg melange)"

echo "pinned toolchain verified: OCaml 5.5.2, opam 2.6.1, Dune 3.24.2, Melange 7.0.1-55"
