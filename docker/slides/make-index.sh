#!/bin/sh
# Writes index.html into $1: one link per deck, a deck being a folder with an index.html, titled
# by that page's <title>. Runs at image build, so the page always lists exactly the decks inside.
set -eu
root="$1"
{
  cat <<'HTML'
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Spark Connect propagation PoC: slides</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 40rem; margin: 4rem auto; padding: 0 1rem; color: #222; }
  h1 { font-size: 1.4rem; }
  li { margin: .6rem 0; }
  a { color: #0b5cad; text-decoration: none; } a:hover { text-decoration: underline; }
  .hint { color: #666; font-size: .9rem; }
  code { font-size: .85rem; color: #666; }
</style>
</head>
<body>
<h1>Spark Connect propagation PoC: slides</h1>
<ul>
HTML
  for page in "$root"/*/index.html; do
    [ -f "$page" ] || continue
    deck="$(basename "$(dirname "$page")")"
    title="$(sed -n 's:.*<title>\([^<]*\)</title>.*:\1:p' "$page" | head -n1)"
    printf '  <li><a href="%s/">%s</a> <code>%s</code></li>\n' "$deck" "${title:-$deck}" "$deck"
  done
  cat <<'HTML'
</ul>
<p class="hint">In a deck: <b>S</b> opens the speaker notes, <b>F</b> goes full screen, <b>Esc</b> shows the overview.</p>
</body>
</html>
HTML
} > "$root/index.html"
