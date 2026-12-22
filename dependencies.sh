#!/bin/bash
set -euo pipefail
umask 077
[[ "$(uname -sm)" == "Linux x86_64" ]] || { echo 'Use Linux x86_64 or Ubuntu 24.04 on WSL2'; exit 2; }
cd "$1"
mkdir -p tools
cd tools
fetch_file(){
 if [[ ! -f "$1" ]] || ! echo "$2  $1"|sha256sum -c --status; then
   curl --retry 3 --fail --silent --show-error --location --proto '=https' "$3" -o "$1.part"
   echo "$2  $1.part"|sha256sum -c -
   mv "$1.part" "$1"
 fi
}
fetch_file age.tgz 63d2f666efd5456eff86c956449ecb322f2b6eb6c5a5af4714ebb318650867cd https://github.com/FiloSottile/age/releases/download/v1.4.0/age-v1.4.0-linux-amd64.tar.gz
tar -xzf age.tgz --strip-components=1 age/age age/age-keygen
fetch_file rclone.zip 76e009a1d5d9325eeec3f9e0f6140c48f7b06a8cc66cec4d8ce8f1024ffa6c31 https://downloads.rclone.org/v1.76.1/rclone-v1.76.1-linux-amd64.zip
python3.12 -I -c "import zipfile,pathlib;pathlib.Path('rclone').write_bytes(zipfile.ZipFile('rclone.zip').read('rclone-v1.76.1-linux-amd64/rclone'))"
chmod 700 rclone age age-keygen
fetch_file zstd.deb b4b2eb8543555897d07fa90c7804fc697d905d6535ffdedfb622266186ab9b84 https://archive.ubuntu.com/ubuntu/pool/main/libz/libzstd/zstd_1.5.5+dfsg2-2ubuntu0.1_amd64.deb
dpkg-deb -x zstd.deb zstd-package
cp zstd-package/usr/bin/zstd zstd
