#!/bin/sh
# Собрать плагин «Маруся» под VK Capsula Mini (aarch64, статический musl) в Docker.
# Образ rust:1-alpine на arm64-хосте даёт нативную сборку aarch64-unknown-linux-musl;
# protoc ставится пакетом protobuf. Результат: out/marusa-plugin и архив
# out/jarvis-plugin-arm64.zip (binary + plugin.json в корне).
#   ./build.sh          — сборка (лог в build.log; крейты и target — в томах Docker)
#   ./build.sh zip      — только упаковать уже собранное
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="$HERE/out"
mkdir -p "$OUT"
if [ "${1:-}" != "zip" ]; then
	docker run --rm -v "$HERE:/w" -w /w -e CARGO_TARGET_DIR=/target -e PROTOC_INCLUDE=/usr/include \
		-v marusa-plugin-cargo:/usr/local/cargo/registry -v marusa-plugin-target:/target \
		rust:1-alpine sh -c 'apk add --no-cache protobuf-dev musl-dev >/dev/null && cargo build --release' > "$HERE/build.log" 2>&1 \
		|| { tail -n 40 "$HERE/build.log"; exit 1; }
	docker run --rm -v marusa-plugin-target:/target -v "$OUT:/out" alpine:3.24 \
		cp /target/release/marusa-plugin /out/marusa-plugin
fi
rm -f "$OUT/jarvis-plugin-arm64.zip"
docker run --rm -v "$OUT:/out" -v "$HERE:/src:ro" alpine:3.24 sh -c \
	'apk add --no-cache zip >/dev/null && cd /out && cp /src/plugin.json . && zip -q jarvis-plugin-arm64.zip marusa-plugin plugin.json && rm plugin.json'
ls -la "$OUT" | cut -c25-100
shasum -a 256 "$OUT/marusa-plugin" | cut -c1-16
