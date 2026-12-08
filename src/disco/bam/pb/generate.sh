#!/usr/bin/env bash
# Regenerates bam_api.pb.[ch] and bam_types.pb.[ch] from the bam-protos
# submodule with upstream's fd_pb_gen.py.  Needs protoc (PROTOC) and a
# Python with the protobuf package (PYTHON).
set -euo pipefail
cd "$(dirname "$0")"

PROTOC=${PROTOC:-protoc}
PYTHON=${PYTHON:-python3}
PROTOS=(bam_types.proto bam_api.proto)

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# The protos import google/protobuf/timestamp.proto without using it.
# fd_pb_gen.py would include a header for it, so drop the import.
for p in "${PROTOS[@]}"; do
  sed '/^import "google\/protobuf\/timestamp.proto";$/d' "../proto/bam-protos/$p" > "$tmp/$p"
done

(cd "$tmp" && "$PROTOC" -I. --include_imports --descriptor_set_out=bam.fds "${PROTOS[@]}")
"$PYTHON" ../../../ballet/pb/fd_pb_gen.py --fds "$tmp/bam.fds" --options . --out . --prefix fd_bam_pb "${PROTOS[@]}"
