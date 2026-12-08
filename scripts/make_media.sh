#!/usr/bin/env bash
# Turn the captured walkthrough into web-friendly files.
#   scripts/make_media.sh docs/media
# Uses $FFMPEG, else ffmpeg on PATH, else the binary from `pip install imageio-ffmpeg`.
set -euo pipefail
dir=${1:-docs/media}
FFMPEG=${FFMPEG:-$(command -v ffmpeg >/dev/null && ffmpeg -version >/dev/null 2>&1 && echo ffmpeg || python -c "import imageio_ffmpeg as f; print(f.get_ffmpeg_exe())")}
cd "$dir"
# mp4 for the portfolio (H.264, plays everywhere, no audio)
"$FFMPEG" -y -loglevel error -i walkthrough.webm -an -c:v libx264 -preset slow -crf 26 -pix_fmt yuv420p \
  -vf "scale=1440:-2,fps=30" -movflags +faststart walkthrough.mp4
# gif for the README (GitHub won't inline an mp4 from the repo): 720px, 7 fps, 2-pass palette
"$FFMPEG" -y -loglevel error -i walkthrough.webm -vf "fps=7,scale=720:-1:flags=lanczos,palettegen=stats_mode=diff" /tmp/ts-palette.png
"$FFMPEG" -y -loglevel error -i walkthrough.webm -i /tmp/ts-palette.png \
  -lavfi "fps=7,scale=720:-1:flags=lanczos[x];[x][1:v]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle" walkthrough.gif
# poster frame
"$FFMPEG" -y -loglevel error -ss 2.5 -i walkthrough.mp4 -frames:v 1 -q:v 3 walkthrough-poster.jpg
ls -la walkthrough.*
