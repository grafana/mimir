#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds the bench's image from the working tree, runs job.yaml in a cluster, waits for its report, adds it to a
# results directory and deletes the job:
#
#   IMAGE_REPO=registry.example.com/me/ingester-bench KUBE_CONTEXT=my-cluster NAMESPACE=my-namespace \
#     RESULTS=~/ingester-bench-results CONFIG=my-comparison.yaml tools/ingester-bench/run-in-kubernetes.sh [extra bench flags...]
#
# CONFIG, configuration files of the ingesters, comma separated, go over defaults.yaml and kubernetes.yaml: an
# ingester's image is the configuration's, or the bench's with the tree's Mimir. PROFILE, a profile file, is put in a
# ConfigMap for the run; NODE_SELECTOR (key=value) places it, and STORAGE_CLASS is the class of its volumes (default the
# cluster's). The cluster's nodes should have the kubelet's static CPU manager policy, so that the containers' CPUs are
# their own.
set -euo pipefail

: "${IMAGE_REPO:?the repository to push the image to}"
: "${KUBE_CONTEXT:?the kubectl context}"
: "${NAMESPACE:?the namespace}"
: "${RESULTS:?the results directory}"
NAME="${NAME:-ingester-bench}"

cd "$(git rev-parse --show-toplevel)"
dir=tools/ingester-bench
MIMIR_DIR="${MIMIR_DIR:-.}"
revision="$(git -C "$MIMIR_DIR" rev-parse --short=10 HEAD)$(git -C "$MIMIR_DIR" diff --quiet HEAD || echo -dirty)"
k() { kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" "$@"; }

# The configuration, merged, for the driver: before building, so that a wrong one fails the run right away.
metadata="$(mktemp)"
mkdir -p "$metadata.config"
go run ./tools/ingester-bench -config="$dir/kubernetes.yaml${CONFIG:+,$CONFIG}" "$@" -print-config > "$metadata.config/config.json"

echo "building $IMAGE_REPO:$revision"
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -C "$MIMIR_DIR" -o "$PWD/$dir/mimir" -ldflags "-X github.com/grafana/mimir/pkg/util/version.Revision=$revision" ./cmd/mimir
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "$dir/ingester-bench" ./tools/ingester-bench
docker buildx build -o type=registry --metadata-file "$metadata" --platform linux/amd64 -t "$IMAGE_REPO:$revision" "$dir"
digest="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["containerimage.digest"])' "$metadata")"

k create configmap "$NAME-config" --from-file="$metadata.config/config.json" --dry-run=client -o yaml | k apply --server-side --force-conflicts -f -
if [[ -n "${PROFILE:-}" ]]; then
  # Server side, as a client side apply keeps the whole profile in an annotation, which is too small for it.
  k create configmap "$NAME-profile" --from-file="profile.json${PROFILE##*.json}=$PROFILE" --dry-run=client -o yaml | k apply --server-side --force-conflicts -f -
fi
# The job of job.yaml, with the images, the configuration, the profile, a node selector and the extra flags.
python3 - "$dir/job.yaml" "$NAME" "$NAMESPACE" "$IMAGE_REPO:$revision@$digest" "$metadata.config/config.json" "${PROFILE:-}" "${NODE_SELECTOR:-}" "${STORAGE_CLASS:-}" "$@" > "$metadata.yaml" <<'PY'
import json, sys
path, name, namespace, image, config, profile, selector, storage, extra = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7], sys.argv[8], sys.argv[9:]
config = json.load(open(config))
# C and D, when configured, run in containers and on volumes like B's.
ids = 'ab' + ''.join(i for i in 'cd' if config.get(i))
images = {i: config.get(i, {}).get('image') or config['common'].get('image') or image for i in ids}
s = open(path).read()
container = s[s.index('        - name: ingester-b\n'):s.index('      # Kafka')]
volume = s[s.index('        - { name: data-b, ephemeral'):s.index('        # - { name: profile, configMap')]
for i in ids[2:]:
    s = s.replace(container, container + container.replace('name: ingester-b', 'name: ingester-' + i).replace('/shared/b.json', f'/shared/{i}.json').replace('IMAGE_B', 'IMAGE_' + i.upper()).replace('data-b', 'data-' + i), 1)
    s = s.replace(volume, volume + volume.replace('data-b', 'data-' + i), 1)
for i in ids:
    s = s.replace('image: IMAGE_' + i.upper(), 'image: ' + images[i])
s = s.replace('image: IMAGE', 'image: ' + image)
s = s.replace('  name: ingester-bench\n', f'  name: {name}\n  namespace: {namespace}\n', 1)
s = s.replace('configMap: { name: ingester-bench-config }', f'configMap: {{ name: {name}-config }}')
if storage:
    s = s.replace('accessModes: [ReadWriteOnce], ', f'accessModes: [ReadWriteOnce], storageClassName: {storage}, ')
if profile:
    file = 'profile.json' + profile.split('.json', 1)[1] if '.json' in profile else 'profile.json'
    s = s.replace('            # - -profile=/profile/profile.json\n', f'            - -profile=/profile/{file}\n')
    s = s.replace('            # - { name: profile, mountPath: /profile }\n', '            - { name: profile, mountPath: /profile }\n')
    s = s.replace('        # - { name: profile, configMap: { name: ingester-bench-profile } }\n', f'        - {{ name: profile, configMap: {{ name: {name}-profile }} }}\n')
if selector:
    key, value = selector.split('=', 1)
    s = s.replace('      shareProcessNamespace: true\n', f'      shareProcessNamespace: true\n      nodeSelector: {{ {key}: {value} }}\n')
# Keep overrides after the defaults and preserve command-line order.
s = s.replace('          # The in-process Kafka', ''.join(f'            - {json.dumps(flag)}\n' for flag in extra) + '          # The in-process Kafka', 1)
print(s)
PY
k delete job "$NAME" --ignore-not-found --wait=true
k apply -f "$metadata.yaml"
# By the job's uid, as the pods of the job it replaced may still be terminating.
uid="$(k get job "$NAME" -o jsonpath='{.metadata.uid}')"

echo "waiting for the run's report"
# By the report being served, which the driver does once the run is done: the driver's log rotates during a run, so the
# line that says it is may no longer be in it.
out="$(mktemp -d)"
forward=
stop_forward() {
  if [[ -n "$forward" ]]; then
    kill "$forward" 2>/dev/null || true
    wait "$forward" 2>/dev/null || true
    forward=
  fi
}
trap stop_forward EXIT

connect() {
  stop_forward
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" port-forward "$pod" 28090:8090 &
  forward=$!
  sleep 3
  kill -0 "$forward" 2>/dev/null
}
while true; do
  pod="$(k get pods -l controller-uid="$uid" -o name | head -1)"
  if [[ -n "$pod" ]] && k get "$pod" -o jsonpath='{.status.containerStatuses[*].state.terminated.reason}' | grep -q .; then
    k logs "$pod" -c driver --tail=50 || true
    echo "a container of the run ended early" >&2
    exit 1
  fi
  if [[ -n "$pod" ]] && [[ "$(k get "$pod" -o jsonpath='{.status.phase}')" == Running ]]; then
    if [[ -z "$forward" ]] || ! kill -0 "$forward" 2>/dev/null; then
      connect || { sleep 5; continue; }
    fi
    if curl -sf --max-time 60 -o "$out/report.json" "http://localhost:28090/report.json"; then break; fi
    stop_forward
  fi
  sleep 30
done
# Fetch the profiles named by the report before a potentially large slow.log.
# Use a file rather than process substitution so a malformed manifest stops cleanup.
python3 - "$out" <<'PYPROFILES'
import json, pathlib, re, sys
out = pathlib.Path(sys.argv[1])
report = json.loads((out / 'report.json').read_text())
ids = 'abcd'[:len(report['ingesters'])]
with (out / 'profiles').open('w') as profiles:
    for case in report.get('cases', []):
        for file in case.get('cpu_profiles', []):
            if not file:
                continue
            if not re.fullmatch(r'cpu-[a-zA-Z0-9_.-]+[.]pb[.]gz', file):
                sys.exit(f"invalid profile name: {file!r}")
            print(file, file=profiles)
    if not report.get('cases'):
        for i in ids:
            print(f'cpu-{i}.pb.gz', file=profiles)
with (out / 'optional').open('w') as optional:
    for i in ids:
        for kind in ('heap', 'allocs'):
            print(f'{kind}-{i}.pb.gz', file=optional)
    print('slow.log', file=optional)
PYPROFILES

# The port-forward may still be alive after the connection to the pod breaks.
download() {
  local file="$1" attempt
  for attempt in 1 2 3; do
    if [[ "$attempt" != 1 ]]; then connect || continue; fi
    if curl -fsS --connect-timeout 5 --max-time 60 -o "$out/download" "http://localhost:28090/$file" &&
       { [[ "$file" != *.pb.gz ]] || gzip -t "$out/download"; }; then
      # Only complete files should be picked up by -add-result.
      cp -n "$out/download" "$out/$file" || return 1
      return 0
    fi
    echo "download failed: $file (attempt $attempt)" >&2
  done
  return 1
}

while IFS= read -r file; do
  if ! download "$file"; then
    echo "Incomplete run in $out. Left $pod for recovery during its hold period. Missing $file." >&2
    exit 1
  fi
done < "$out/profiles"

# -add-result renders the HTML locally. Heap, allocation profiles and slow reads are optional.
while IFS= read -r file; do
  download "$file" || echo "Skipping optional $file" >&2
done < "$out/optional"
go run ./tools/ingester-bench -results="$RESULTS" -add-result="$out/report.json"
k delete job "$NAME" --wait=false
