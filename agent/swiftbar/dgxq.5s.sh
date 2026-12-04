#!/usr/bin/env bash
# <xbar.title>DGX queue</xbar.title>
# <xbar.desc>GPU state of the DGX Spark queue, refreshed every 5 seconds.</xbar.desc>
# <bitbar.refreshOnOpen>true</bitbar.refreshOnOpen>
#
# A SwiftBar (or xbar) menu bar plugin. Install: copy this file into your SwiftBar plugin folder and make it
# executable (chmod +x). It only reads: `dgxq status --brief` prints one line and exits 0 free, 20 busy, 21 foreign GPU
# use, 22 held, 23 unknown, 24 reserved. Click the item for the full status.
export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

line="$(dgxq status --brief 2>/dev/null)"
code=$?
if [ -z "$line" ]; then
  echo "DGX ?"
  echo "---"
  echo "dgxq cannot reach the Spark | color=red"
  exit 0
fi

case "$code" in
  0) title="DGX free" ;;
  20) title="DGX busy" ;;
  21) title="DGX foreign use" ;;
  22) title="DGX held" ;;
  24) title="DGX reserved" ;;
  *) title="DGX ?" ;;
esac

echo "$title"
echo "---"
echo "$line"
echo "Open full status | bash=/usr/bin/env param1=dgxq param2=watch param3=--once terminal=true"
echo "Live view | bash=/usr/bin/env param1=dgxq param2=watch terminal=true"
