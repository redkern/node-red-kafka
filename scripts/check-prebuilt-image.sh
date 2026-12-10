#!/bin/sh
set -eu

if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
  echo "Expected exactly one palette tarball" >&2
  exit 1
fi

apk del --no-network devtools >/dev/null
for tool in cc c++ gcc g++ make gmake cmake python python3; do
  if command -v "$tool" >/dev/null 2>&1; then
    echo "Build tool remains in image: $tool" >&2
    exit 1
  fi
done
if [ -e /data/node_modules/@confluentinc/kafka-javascript ]; then
  echo "Native Kafka client is already installed in the image" >&2
  exit 1
fi
REDKERN_PALETTE_TARBALL=$1
export REDKERN_PALETTE_TARBALL
su -s /bin/sh node-red -c '
  set -eu
  cd /data
  npm install --foreground-scripts --no-audit --no-fund "$REDKERN_PALETTE_TARBALL"
  node -e "
    const { createRequire } = require(\"node:module\");
    const packagePath = require.resolve(\"@redkern/node-red-kafka/package.json\");
    const palette = require(packagePath);
    if (palette.dependencies[\"@confluentinc/kafka-javascript\"]) throw new Error(\"Native Kafka client is a runtime dependency\");
    const fromPalette = createRequire(packagePath);
    if (typeof fromPalette(\"kafkajs\").Kafka !== \"function\") throw new Error(\"KafkaJS failed to load\");
    require(\"@redkern/node-red-kafka/testing\");
    console.log(\"KafkaJS runtime installed without a native Kafka addon\");
  "
'
