#!/bin/sh
# Runs Datahike's test namespaces that pass on Jolt, opens file stores and
# dumps written by the other runtime in both directions, and transacts from
# Jolt through a JVM Kabel writer. Set JOLT to a Jolt executable to skip the
# download.
set -eu
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
if [ -z "${JOLT:-}" ]; then
  archive=jolt-v0.8.32-x86_64-linux.tar.gz
  (cd "$out"
   curl -fsSL --retry 3 -O "https://github.com/jolt-lang/jolt/releases/download/v0.8.32/$archive"
   echo "947c850f1b8ba3a6b15da8f9584f411729107f30c190738193897289d22bca21  $archive" | sha256sum -c -
   tar -xzf "$archive")
  JOLT="$out/${archive%.tar.gz}/jolt"
fi

clojure -T:build prep-lib
jvm() { clojure -Sdeps '{:aliases {:jolt-cases {:extra-paths ["test-jolt"]}}}' -M:jolt-cases -m "$@"; }
jolt() { (cd test-jolt && "$JOLT" -m "$@"); }

(cd test-jolt && "$JOLT" -M:test)

# File stores, under both serializers: one runtime creates the store, the
# other reads and transacts, and the first reopens it.
for s in FressianSerializer BoringSerializer; do
  jvm store-cases create "$out/jvm-$s" "$s"
  jolt store-cases update "$out/jvm-$s" "$s"
  jvm store-cases verify "$out/jvm-$s" "$s"
  jolt store-cases create "$out/jolt-$s" "$s"
  jvm store-cases update "$out/jolt-$s" "$s"
  jolt store-cases verify "$out/jolt-$s" "$s"
done

# Dumps: each runtime imports what the other exported.
jolt dump-cases export "$out/jolt-dump"
jvm dump-cases import "$out/jolt-dump"
jvm dump-cases export "$out/jvm-dump"
jolt dump-cases import "$out/jvm-dump"
jolt dump-cases import "$out/jolt-dump"

# The Kabel writer: a JVM server, a Jolt client that transacts through it, and
# a second Jolt client that syncs the same commit into an empty replica.
mkdir "$out/kabel"
clojure -Sdeps '{:aliases {:jolt-kabel {:extra-paths ["test-jolt"]
                                        :extra-deps {org.replikativ/kabel {:mvn/version "0.3.144"}
                                                     org.replikativ/konserve-sync {:mvn/version "0.1.42"}}}}}' \
  -M:jolt-kabel -m kabel-server "$out/kabel" &
server=$!
i=0
until [ -s "$out/kabel/url" ]; do
  kill -0 "$server" 2>/dev/null || { echo "Kabel server exited before serving" >&2; exit 1; }
  i=$((i + 1)); [ "$i" -lt 300 ] || { kill "$server"; echo "Kabel server did not start" >&2; exit 1; }
  sleep 1
done
(cd test-jolt && "$JOLT" -M:kabel -m kabel-client "$out/kabel" write &&
                 "$JOLT" -M:kabel -m kabel-client "$out/kabel" reconnect) || { kill "$server"; exit 1; }
touch "$out/kabel/done"
wait "$server"
