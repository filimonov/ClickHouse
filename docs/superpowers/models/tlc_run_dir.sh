#!/usr/bin/env bash

# Reserve a new directory for one runner invocation and print its path: `prefix` plus a random suffix.
# TLC state, logs and generated configs go inside, because concurrent runs that share any of them
# corrupt each other's verdicts.
make_tlc_run_dir() {
  local prefix="$1"
  mkdir -p -- "$(dirname -- "$prefix")" || return 1
  mktemp -d -- "${prefix}-XXXXXX"
}
