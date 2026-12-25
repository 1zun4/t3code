#!/usr/bin/env bash
set -euo pipefail

name=$(cat fork/name)
icon=fork/icon.png
repo=$GITHUB_REPOSITORY
magick=$(command -v magick || command -v convert)

swap() {
  grep -qF -- "$2" "$1" || { echo "fork/identity.sh: $1 no longer contains $2" >&2; exit 1; }
  FROM=$2 TO=$3 perl -0pi -e 's/\Q$ENV{FROM}\E/$ENV{TO}/g' "$1"
}

swap apps/desktop/package.json '"productName": "T3 Code (Beta)"' "\"productName\": \"$name\""
swap apps/desktop/src/app/DesktopEnvironment.ts 'APP_BASE_NAME = "T3 Code"' "APP_BASE_NAME = \"$name\""
swap apps/web/src/branding.ts '?? "T3 Code"' "?? \"$name\""
swap apps/web/vite.config.ts 'baseName: "T3 Code"' "baseName: \"$name\""
swap apps/web/index.html 'T3 Code' "$name"
swap apps/web/public/manifest.webmanifest '"T3 Code"' "\"$name\""
swap apps/web/src/components/sidebar/SidebarChrome.tsx \
  '<T3Wordmark aria-label="T3" className="h-[1cap] w-auto shrink-0" />' "<span>${name% Code}</span>"
swap apps/web/src/components/ui/standalone-page.tsx \
  '<T3Wordmark className="h-3 w-auto shrink-0 text-foreground" aria-hidden />' \
  "<span className=\"text-lg font-medium tracking-tight text-foreground\">${name% Code}</span>"
swap apps/web/src/components/ui/standalone-page.tsx 'aria-label="T3 Code"' "aria-label=\"$name\""
swap scripts/build-desktop-artifact.ts '"T3-Code-$' "\"${name// /-}-\$"
swap scripts/build-desktop-artifact.ts 'author: "T3 Tools"' "author: \"${repo%/*}\""
swap scripts/build-desktop-artifact.ts '"T3 Code is an open-source' \
  "\"$name is an unofficial fork of T3 Code, not affiliated with T3 Tools, Inc. It is an open-source"
sed -i '/█/d' scripts/install.sh
sed -i -E '/^    "[ #^_]+",?$/d' scripts/install.ps1
swap scripts/install.sh 'T3 Code' "$name"
swap scripts/install.ps1 'T3 Code' "$name"

swap packages/shared/src/cliRelease.ts '"pingdotgg/t3code"' "\"$repo\""
swap apps/desktop/src/app/DesktopStartupRecovery.ts 'https://github.com/pingdotgg/t3code/' "https://github.com/$repo/"
swap scripts/install.sh 'repo="pingdotgg/t3code"' "repo=\"$repo\""
swap scripts/install.ps1 'repo = "pingdotgg/t3code"' "repo = \"$repo\""

cat >apps/web/src/components/T3Wordmark.tsx <<'TSX'
import type { SVGProps } from "react";

export function T3Wordmark(props: SVGProps<SVGSVGElement>) {
  return (
    <svg {...props} viewBox="0 0 192 192" xmlns="http://www.w3.org/2000/svg">
      <image href="/icon-192x192.png" width="192" height="192" />
    </svg>
  );
}
TSX

resize() { "$magick" "$icon" -resize "${1}x$1" "assets/prod/$2"; }
resize 1024 black-universal-1024.png
resize 180 t3-black-web-apple-touch-180.png
resize 16 t3-black-web-favicon-16x16.png
resize 32 t3-black-web-favicon-32x32.png
resize 192 t3-black-web-icon-192x192.png
resize 512 t3-black-web-icon-512x512.png
cp fork/icon-maskable.png assets/prod/t3-black-web-icon-maskable-512x512.png
for file in t3-black-web-favicon.ico t3-black-windows.ico; do
  "$magick" "$icon" -define icon:auto-resize=256,128,64,48,32,24,16 "assets/prod/$file"
done
cp fork/badge.png apps/web/public/notification-badge.png
install -Dm644 fork/android/assetlinks.json apps/web/public/.well-known/assetlinks.json
