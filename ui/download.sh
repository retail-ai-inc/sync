#!/bin/sh
# Downloads the web UI named in version.env and unpacks it into ui/dist.
set -eu

cd "$(dirname "$0")"
. ./version.env

url="https://github.com/retail-ai-inc/sync-ui/releases/download/$UI_VERSION/dist.zip"
work=$(mktemp -d)
# Puts the previous UI back if the script ends before the new one is in place.
cleanup() {
	# A second Ctrl-C must not stop this half way.
	trap '' HUP INT TERM
	if [ ! -e dist ] && [ -d dist.old ]; then
		mv dist.old dist
	fi
	rm -rf "$work" dist.new
}
trap cleanup EXIT
# Some shells skip the EXIT trap when a signal ends them.
trap 'exit 1' HUP INT TERM

echo "Downloading the UI $UI_VERSION"
if command -v curl >/dev/null 2>&1; then
	curl -fsSL --retry 3 -o "$work/dist.zip" "$url"
else
	wget -q -O "$work/dist.zip" "$url"
fi

if command -v sha256sum >/dev/null 2>&1; then
	actual=$(sha256sum "$work/dist.zip" | cut -d ' ' -f 1)
else
	actual=$(shasum -a 256 "$work/dist.zip" | cut -d ' ' -f 1)
fi
if [ "$actual" != "$UI_SHA256" ]; then
	echo "The UI $UI_VERSION has SHA-256 $actual, and version.env expects $UI_SHA256" >&2
	exit 1
fi

# Replaced and not unpacked over: file names carry a content hash, so files of
# another version would stay behind.
unzip -q "$work/dist.zip" -d "$work"
if [ ! -f "$work/dist/index.html" ]; then
	echo "The UI $UI_VERSION has no dist/index.html in its zip, so ui/dist is left as it was" >&2
	exit 1
fi
# The temporary directory may be on another filesystem, where mv is a copy that
# can fail half way. That copy finishes before the previous UI is touched, and
# what is left are renames.
rm -rf dist.new
mv "$work/dist" dist.new
if [ -d dist ]; then
	rm -rf dist.old
	mv dist dist.old
fi
mv dist.new dist
rm -rf dist.old
echo "Unpacked into ui/dist"
