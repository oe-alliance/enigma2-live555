# enigma2-live555

Live555/GStreamer D-Bus daemon for Enigma2 transcoding output.

This is the neutral Enigma2 Live555 streaming daemon. It uses Enigma2
existing stream/transcode machinery and GStreamer as the ingest layer.

On Dream hardware with the VENC/AENC device API, the daemon uses the ported
Dream `dreamaudiosource`/`dreamvideosource` GStreamer elements as the Dream
backend. That backend is hardware-specific and requires `/dev/venc0` plus
`/dev/aenc0`. Other boxes must use the generic encoder backend
through the existing local streamserver/transcoding path.

## First target

- D-Bus service: `org.enigma2.Live555`
- D-Bus object: `/org/enigma2/Live555`
- D-Bus interface: `org.enigma2.Live555`
- RTSP output through Live555.
- Default RTSP port: `5554` (`554` is already owned by Enigma2 on the target images).
- Initial RTSP media format: MPEG-TS over RTP (`MP2T`).
- Ingest through a backend-specific GStreamer pipeline with an `appsink`.

RTSP and HLS client count changes are emitted on D-Bus with the client host
where the protocol can provide it. The Enigma2 `eStreamServer` bridge mirrors
those clients into `streamStatusChanged` and `getConnectedClients()`, so
OpenWebIF, standby checks, and skins see Live555 RTSP/HLS clients in the same
client list as normal `8001` streamserver clients.

The default intended live-TV source is Enigma2 local streamserver:

```text
http://127.0.0.1:8001/<serviceref>?bitrate=<bps>&encoder=<auto|0|1>&width=<w>&height=<h>&framerate=<fps>&vcodec=<h264|h265>
```

That lets Enigma2 keep ownership of the hardware encoder allocation.
`encoder=auto` is the default and asks Enigma2 for the first free encoder; fixed
values 0 and 1 remain available for diagnostics. The daemon repackages the
result for RTSP and HLS clients.
For non-Dream boxes this is the primary backend: the StreamServer control layer
passes the selected service reference, bitrate, resolution, framerate, video
codec, aspect-ratio value, and interlaced value to the daemon, and the daemon
opens the matching local `8001` transcoding URL. HDMI-IN uses the normal Enigma2
HDMI-IN service reference, so boxes with a working HDMI transcoder can use the
same Live555 RTSP/HLS output path.

Codec handling is backend-specific:

- BCM boxes: H.264 transcoding only.
- modern HiSilicon/Hisi boxes: H.264 or H.265/HEVC where
  `/proc/stb/encoder/*/vcodec_choices` supports it. The daemon verifies AVC
  stream type `0x1b` versus HEVC stream type `0x24` in the MPEG-TS PMT. For
  HEVC it recognizes BLA/IDR/CRA IRAP NAL units (types 16-21) and VPS/SPS/PPS
  (32/33/34), including Annex-B start codes split across TS packets. H.264
  retains the proven v9 RAI-based path. HLS validates coarse Hisi PCR cadence
  against elapsed GStreamer source time instead of treating every gap over two
  seconds as a discontinuity. HEVC segment selection can cut at the current IRAP
  when waiting for another observed GOP would overshoot the segment target. The
  same predictive rule is enabled for H.264 only when the current access interval
  is confirmed by sparse PCR, preserving the normal v9 H.264 path elsewhere.
- Dreamsource backend: H.264 first.

RTSP `MP2T` carries either H.264 or H.265 inside MPEG-TS. Raw elementary-stream
RTSP later needs separate H.264/H.265 Live555 subsessions.

## Build

```sh
meson setup build
ninja -C build
```

If the image does not ship a `live555.pc`, the Meson file falls back to the
usual Live555 library names and include directories.

Enigma2 uses SysV init, not systemd. The package installs:

- `/etc/init.d/enigma2-live555`
- `/etc/dbus-1/system.d/enigma2-live555.conf`

The daemon is intentionally **not** registered in the boot runlevels and no
D-Bus activation service is installed. The optional `TranscodingSettings`
plugin starts it only after HLS or RTSP is enabled on port 8001 and stops it
when neither endpoint is required. The daemon still owns
`org.enigma2.Live555` normally after it has been started.

## Runtime pipeline

On Dream hardware with `/dev/venc0` and `/dev/aenc0`, the preferred pipeline
uses the existing open Dream GStreamer source elements:

```text
mpegtsmux name=mux
dreamvideosource name=dreamvideosource0 ! h264parse ! video/x-h264,stream-format=byte-stream,alignment=au ! queue ! mux.
dreamaudiosource name=dreamaudiosource0 ! aacparse  ! queue ! mux.
mux. ! appsink name=rtsp_sink
```

The video branch is linked first so `mpegtsmux` selects the video PID as PCR
carrier. VLC live playback becomes unstable if the PMT advertises the AAC PID as
`pid_pcr`.
Because Dreamsource audio can still produce the first live buffer, the RTSP mux
branch also gates audio until the first video buffer reaches the mux path. This
keeps PCR on the video PID even when audio starts slightly earlier than video.

The Enigma2 StreamServer plugin/control layer is the configuration source. It
sets the D-Bus encoder properties, and the daemon applies those settings
directly to `dreamaudiosource` and `dreamvideosource` (`bitrate`, `input-mode`,
`caps`, GOP settings, level, profile, etc.). This mirrors Dream's old open
`dreamrtspserver` source graph; only the RTSP network side is moved toward
Live555. The daemon keeps matching fallback defaults for direct daemon tests,
but normal images should get their values from the plugin.
The live defaults follow Dream's StreamServer control layer: `720x576`,
`23.976` as the user-facing framerate, `1500` kbit/s video, `96` kbit/s audio,
automatic GOP (`gopLength=0`), `bFrames=2`, `pFrames=4`, `slices=0`,
H.264 level `3.1`, and profile `main`.
Width, height, profile, and framerate are also reflected in the GStreamer caps.
The framerate may be supplied either as normal fps (`25`) or as Enigma2-style
milli-fps (`25000`).
The Dreamsource hardware caps currently accept only these output resolutions:
`720x576`, `1280x720`, and `1920x1080`. Unsupported requested sizes are mapped
to the nearest usable Dreamsource mode before the pipeline is started. For
example, a `640x360` request is sent to Dreamsource as `1280x720`; use bitrate
settings to control bandwidth on DM9x0 rather than unsupported caps.
Dreamsource framerate caps are also fixed to `25/1`, `30/1`, `50/1`, and
`60/1`; Enigma2-style `25000` is normalized to `25/1`.

The DM920 smoke test has confirmed this backend with a running live service:
the standalone probes produced H.264, AAC/ADTS, and MPEG-TS samples. A `0` byte
sample without live TV is expected in `input-mode=0`, because the encoder
follows the currently decoded live service.

The old Dream live server packages also show the same device API across the
available builds:

- `dreamliveserver_1.5_mips32el`: `/dev/venc0`, `/dev/aenc0`
- `dreamliveserver_1.5_cortexa15hf-neon-vfpv4`: `/dev/venc0`, `/dev/aenc0`
- `dreamliveserver_1.6_aarch64`: `/dev/venc0`, `/dev/aenc0`

That points to the old Dream live-server packages using the same encoder
abstraction across mips32el, cortexa15hf, and aarch64. Each model still needs a
real smoke test because ioctl support and device nodes can differ by image,
kernel, and driver generation.

The Dream Two Enigma2 export from 2026-06-20 is an important counterexample:
it has no `/dev/venc0`, no `/dev/aenc0`, no `dreamvideosource`, and no
`dreamaudiosource`. It exposes Enigma2's built-in `eStreamServer`,
`eRTSPStreamServer`, and an `eEncoder`/Amlogic-style stack instead. On that
image the first target is the generic Enigna2 HTTP-TS backend on port `8001`,
not the Dreamsource backend.

The first daemon-level DM920 test is also confirmed: `enigma2-live555` listens
on port `5554`, VLC can open `rtsp://<box-ip>:5554/stream`, and RTSP/HLS both
start. Direct Dreamsource TS recordings are clean, so delivery checks should
focus on the generated RTSP/HLS transport stream timestamps and segment
availability.

The first HLS path is wired through the same GStreamer source as RTSP. The
Dreamsource graph produces one MPEG-TS appsink; the daemon feeds that TS into
Live555 for RTSP and also cuts complete HLS segments into an in-memory ring.
This follows the same shape seen in DreamOS' closed live server symbols
(`BufferedSegment`/`BufferedSegmentSink`) and avoids racing clients against
playlist or segment files that are still being written. The first test URL is:

```text
http://<box-ip>:8090/stream.m3u8
```

Web clients can explicitly release their HLS source instead of waiting for the
playlist-client timeout:

```text
DELETE http://<box-ip>:8090/stream.m3u8?<same-query-as-playback>
```

The response is sent only after the daemon control loop has stopped an unused
GStreamer source, closing the local Enigma2 `8001` encoder connection or the
Dreamsource encoder pipeline. If another HLS or RTSP client still uses the
shared source, only the requesting HLS client is removed. OpenWebif WebTV adds a
unique `webtv_session` query value to
each playback URL and waits for this `DELETE` before checking, zapping, or
opening the next service. Late playlist reloads from the stopped session receive
`410 Gone`, while the next WebTV session can start immediately. Transport-stream
segment requests do not count as client heartbeats; only playlist reloads keep
an HLS client active.

The built-in HLS HTTP server accepts clients concurrently, so a slow segment
download from one client does not block playlist or segment requests from
another client. Completed segments are immutable and shared by reference between
HTTP clients, so serving a segment does not copy the full TS payload under the
live segmenter's lock. Playlists are served uncached, while immutable `.ts`
segments are cacheable for a short time.

The D-Bus method is:

```sh
dbus-send --system --print-reply \
  --dest=org.enigma2.Live555 \
  /org/enigma2/Live555 \
  org.enigma2.Live555.enableHLS \
  boolean:true string:"stream" uint32:8090 string:"" string:""
```

If a local RTSP capture plays cleanly but VLC live playback still shows short
disturbances, the encoded TS is likely valid and the remaining problem is live
delivery jitter. The RTSP path keeps a larger in-daemon TS buffer and disables
appsink dropping. New RTSP clients wait for the first H.264 random-access join
point before delivery starts. At join time the daemon sends the current PSI
frame first and then jumps directly to the matching H.264 decoder start point,
instead of replaying the complete gap between PAT/PMT and SPS/PPS/IDR. RTSP
feeds Live555's
`MPEG2TransportStreamFramer` by default with paced input from the daemon buffer,
so RTP timing is derived through Live555's normal MPEG-TS/PCR path without an
initial ring-buffer burst. The daemon still keeps the direct MP2T pacing source
for A/B testing; set
`ENIGMA2_LIVE555_DIRECT_TS_RTP=1` to use it. The daemon logs
`RTSP framed source skipped=...` only if an active RTSP client actually falls
behind the rolling buffer.

On Enigma2 the init script reads `/etc/default/enigma2-live555` with automatic
export, so daemon-level A/B flags can be tested like this:

```sh
echo 'ENIGMA2_LIVE555_DIRECT_TS_RTP=1' > /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

Remove the file or clear the variable to return to the default
`MPEG2TransportStreamFramer` path. For VLC live playback comparisons, use a
larger client cache first:

```sh
vlc --rtsp-tcp --network-caching=3000 --rtsp-caching=3000 rtsp://<box-ip>:5554/stream
vlc --network-caching=5000 http://<box-ip>:8090/stream.m3u8
```

For HLS live clients the daemon serves a rolling in-memory live window. Segments
are only added to the playlist after they are complete and start on an H.264
random-access point. The daemon keeps more segments in memory than it advertises
in the playlist, so a segment from a freshly downloaded playlist remains
available while the next live segment is cut.

The first usable playlist is held back until at least three complete segments
exist. It then publishes all completed segments and includes `EXT-X-START` so a
new player begins behind the live edge with downloadable media already
available. This avoids the former startup state in which delay `2` exposed only
one segment and the player could stop at the first transition.

The stable HLS values are built into the daemon and require no
`/etc/default/enigma2-live555` file:

```text
ENIGMA2_LIVE555_HLS_TARGET_DURATION=4
ENIGMA2_LIVE555_HLS_PLAYLIST_DELAY_SEGMENTS=2
ENIGMA2_LIVE555_HLS_PLAYLIST_SEGMENTS=10
ENIGMA2_LIVE555_HLS_PLAYLIST_TARGET_DURATION=6
```

Environment variables with these names remain optional overrides. For example,
the startup prefill can be changed temporarily through
`/etc/default/enigma2-live555`:

```sh
echo 'ENIGMA2_LIVE555_HLS_PLAYLIST_DELAY_SEGMENTS=1' >> /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

For an A/B test without the preferred live-edge start hint, disable
`EXT-X-START` without changing segment or playlist timing:

```sh
echo 'ENIGMA2_LIVE555_HLS_EXT_X_START=0' >> /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

The default is enabled. Values `0`, `false`, `no`, and `off` omit the
`#EXT-X-START` line from live playlists.

The number of completed segments advertised in both bootstrap and live
playlists can be changed independently for testing:

```sh
echo 'ENIGMA2_LIVE555_HLS_PLAYLIST_SEGMENTS=6' >> /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

The default is `10`; accepted values are `1` through `16`. The daemon continues
to retain up to 16 segments internally, so reducing the advertised window does
not remove the delivery reserve for requests based on an older playlist.

`EXT-X-TARGETDURATION` is fixed for the complete HLS session. It must not
oscillate while a client is playing. By default the playlist target is the
configured segment target plus two seconds, so a segment target of `4` produces
a fixed playlist target of `6`. It can be overridden independently:

```sh
echo 'ENIGMA2_LIVE555_HLS_PLAYLIST_TARGET_DURATION=6' >> /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

If a segment rounds above the fixed value, the daemon logs
`HLS segment duration ... exceeds fixed playlist target`. Increase only the
playlist target in that case; do not increase the segment-cut target merely to
silence the warning.

For live playback diagnostics, `ENIGMA2_LIVE555_VIDEO_ONLY=1` disables audio for
both HLS and RTSP. `ENIGMA2_LIVE555_RTSP_VIDEO_ONLY=1` disables the audio branch
only for the RTSP MPEG-TS mux. These are not user-facing modes; they are useful
to separate video delivery/timestamp issues from VLC audio/video clock coupling.
The Dreamsource live graph inserts SPS/PPS at every IDR
(`h264parse config-interval=-1`) so HLS segments and RTSP join points always
have decoder configuration near keyframes. When the GStreamer
`h264timestamper` element is available, it is inserted before the MPEG-TS mux to
normalize H.264 DTS/PTS for both HLS and RTSP live delivery. With Dreamsource
B-frames the daemon also shifts video PTS by one frame before `mpegtsmux`, which
keeps MPEG-TS packets legal (`PTS >= DTS`) without changing the relative video
timeline. For diagnostics this automatic offset can be overridden in
`/etc/default/enigma2-live555`:

```sh
echo 'ENIGMA2_LIVE555_VIDEO_PTS_OFFSET_MS=0' >> /etc/default/enigma2-live555
/etc/init.d/enigma2-live555 restart
```

For non-Dreamsource OpenATV boxes, the daemon uses the selected D-Bus
`serviceRef`, encoder selector, and the new `TranscodingSettings` bitrate,
resolution, framerate, codec, aspect-ratio, and interlaced settings to generate
an OpenATV HTTP encoder pipeline:

```text
souphttpsrc location="http://127.0.0.1:8001/<serviceref>?bitrate=<bps>&encoder=<auto|0|1>&width=<w>&height=<h>&framerate=<fps>&vcodec=<h264|h265>&acodec=aac&aspectratio=<0|1|2>&interlaced=<0|1>"
```

That pipeline ends in:

```text
tsparse set-timestamps=true ! appsink name=rtsp_sink emit-signals=true sync=false
```

This path feeds the same TS appsink as Dreamsource. RTSP republishes it through
Live555, and HLS can cut the incoming TS into the same in-memory segment ring as
long as Enigma2's `8001` encoder URL produces a valid transport stream.

Development example for an already-transcoded TS source:

```sh
ENIGMA2_LIVE555_PIPELINE='souphttpsrc location="http://127.0.0.1:8001/1:0:1:...?... " is-live=true ! queue ! tsparse set-timestamps=true ! appsink name=rtsp_sink emit-signals=true sync=false max-buffers=64 drop=true' \
enigma2-live555 --rtsp
```

RTSP and HLS requests can carry Dream-compatible URI parameters:

```text
rtsp://<box-ip>:5554/stream?ref=<urlencoded-serviceref>&video_bitrate=1500&audio_bitrate=96
http://<box-ip>:8090/stream.m3u8?ref=<urlencoded-serviceref>&video_bitrate=1500&audio_bitrate=96
```

The daemon emits `uriParametersChanged` with the raw query string. Enigma2's
`StreamServerControl` applies `ref`, `video_bitrate`, and `audio_bitrate` like
DreamOS does.

The current generic path asks Enigma2's own streamserver on port `8001`
to allocate the encoder and then republishes the result through Live555/RTSP or
the in-memory HLS segmenter.

For RTSP, the Enigma2 HTTP encoder source is started on the first real RTSP
client session. When the last RTSP client disconnects the source is kept alive
for 30 seconds by default, then stopped if no client reconnects. This avoids
rapid encoder start/stop loops from RTSP clients that probe or reconnect. The
delay can be overridden with `ENIGMA2_LIVE555_RTSP_STOP_DELAY_MS`. HLS remains
service-level because its segmenter keeps a live segment window while enabled.

The generic Enigma2 backend requires `souphttpsrc`, `tsparse`, `queue`, and
`appsink` at runtime.

On Enigma2 init.d systems, optional daemon environment can be placed in
`/etc/default/enigma2-live555`.
The init script is intended for on-demand use by the plugin. Running it manually
is still supported, but it is not started automatically during boot or package
installation.

## TranscodingSettings integration

Enigma2 optional `TranscodingSettings` SystemPlugin is the user-facing
configuration for this daemon. It uses only the new
`config.plugins.transcodingsettings` namespace. Legacy transcoding plugins and
their configuration remain untouched for images that still use them.

- generic Enimga2 backend: `eEncoder`, `/proc/stb/encoder/*`, `/dev/encoderN`,
  exposed as `http://127.0.0.1:8001/<serviceref>?...`
- Dream backend: `dreamvideosource`, `dreamaudiosource`, `/dev/venc0`, `/dev/aenc0`

### Low-resource HLS boundary mode (v4)

For Enigma2 transcoder TS output, the built-in HLS segmenter tracks the start of each video PES and uses the encoder's MPEG-TS
`random_access_indicator` as confirmation. If the marker is a few TS packets
after PUSI, only that small PES prefix is moved to the new segment. This keeps
the PES header and IDR access unit together without buffering and copying every
complete video PES. The
startup log contains `boundary=video-pes+rai zeroCopy=1` when this mode is
active. Segment creation is zero-copy; routine segment logs are intentionally
sparse to avoid synchronous file/syslog I/O in the `appsink` callback. A line
`HLS segmenter push slow ...` indicates that segment processing itself occupied
the streaming callback for at least 100 ms.

### Low-jitter HLS hot path (v5)

On resource-constrained Enigma2 receivers, the HLS-only `appsink` callback no
longer emits periodic INFO statistics while media is flowing. The first sample,
the first completed segment, and all warnings are still logged. Completed
segment storage is also recycled once the ring is full when no HTTP worker still
references the retired segment. This keeps v4's `video-pes+rai` boundary logic
unchanged while removing periodic logging and most steady-state large-vector
allocator churn from the streaming callback. The startup marker is
`zeroCopy=1 recycle=1 hotPathInfoLogs=0`.

When the source stops, the daemon emits aggregate `hlsPushMax`, `over5ms`, and
`over20ms` counters. These measurements are collected without per-sample log
I/O and make remaining CPU or allocator stalls visible after a test run.

### Fixed HLS HTTP workers and gap diagnostics (v6)

The HLS HTTP endpoint uses two persistent worker threads and a bounded queue
instead of creating and detaching a new thread for every playlist or transport-
stream request. This keeps thread-stack allocation and scheduler churn out of
steady-state HLS playback on resource-constrained receivers. Request headers are
read completely, including headers split across TCP packets, with a 16 KiB
limit.

When the last HLS client becomes inactive, the daemon writes one aggregate
`HLS HTTP stats` line. It includes request counts, peak active workers, peak
queue depth, maximum segment-send time, and send-delay counters. When the source
stops, `sampleGapMax`, `gapOver1500ms`, and `gapOver2500ms` show whether the
upstream GStreamer/encoder delivery itself paused. These are counters only; no
periodic logging is added to the `appsink` streaming callback. HLS segmentation
and playlist behavior remain identical to v5.

### Event-driven, PCR-paced RTSP path and transport diagnostics (v7)

The RTSP read side now shares immutable transport-stream blocks with the ring
instead of deep-copying each large GStreamer block while holding the ring
mutex. Retired buffers are recycled when no client still references them. A
Live555 event trigger wakes each waiting source when new TS data arrives; the
old 10 ms polling loop is used only when no event-trigger slot is available.

The normal RTSP path still uses `MPEG2TransportStreamFramer`, but the input is no
longer paced once per large `appsink` block. Live555 derives the duration of
1316-byte (7 TS packet) chunks from MPEG-TS PCR, which smooths RTP output and
keeps transmission timing tied to the stream clock. UDP RTP sockets request a
256 KiB send buffer. The existing `ENIGMA2_LIVE555_DIRECT_TS_RTP=1` diagnostic
mode bypasses the PCR framer and uses a smoothed byte-rate estimate instead.

RTSP joins are based on PAT/PMT, video PES start, and the MPEG-TS random-access
indicator. A PES start that falls in the preceding `appsink` block remains the
join prefix, so a client does not start after the PES header. No full-PES buffer
or segment-sized copy is introduced.

No periodic INFO logging runs in the RTSP or GStreamer media hot paths. At
session teardown the daemon emits aggregate `RTSP source stats`, `RTSP RTP
stats`, and `RTSP buffer stats`. RTCP receiver reports, when supplied by the
client, add packet-loss, jitter, and RTT values. At source stop, `MPEG-TS
integrity` reports sync loss, discarded bytes, TEI, scrambling, continuity
errors, random-access/PCR counts, large PCR gaps, and backwards PCR movement.
From v8 onward this full second scan runs only while an RTSP client is active;
HLS keeps its own lightweight PCR clock statistics.

### Native Live555 PCR clock for HLS (v8)

HLS segment timing now follows the same transport-clock principle as Live555's
native HLS path. The daemon reads the 27 MHz PCR directly from the incoming
188-byte MPEG-TS packets, handles wraparound/discontinuities, and uses the
GStreamer block timestamp only until the first valid PCR arrives. The actual
cut remains at the next complete H.264 video PES confirmed by the random-access
indicator, so the low-resource v4/v5 boundary behavior is retained while the
4.4/5.3-second quantization caused by large `appsink` blocks is removed.

The native Live555 `HLSSegmenter` itself is intentionally not inserted here. It
accepts a Live555 `MPEG2TransportStreamMultiplexor` (elementary streams are
remultiplexed) and writes segment files synchronously. This daemon receives an
already multiplexed Enigma2 transport stream and serves a RAM-backed segment
ring; reusing Live555's PCR timing and PAT/PMT boundary rules avoids the CPU,
memory, and flash-I/O cost of demuxing and remuxing the stream.

When no RTSP client is connected, the v7 RTSP ring and full integrity scanner
are now bypassed completely. They are enabled dynamically when an RTSP client
joins, preserving the detailed RTSP diagnostics without adding a second TS scan
to HLS-only playback.

The relevant log markers are:

```text
HLS segment clock locked to MPEG-TS PCR ...
HLS buffered segment ... clock=pcr
Stopped HLS segment ring ... pcrGapMax=... pcrResets=... pcrBackwards=...
```


### HiSilicon H.265/HEVC segment and join handling (v10)

The generic Enigma2 backend can request `vcodec=h265`. The daemon now verifies
that the returned transport stream really advertises HEVC (`stream_type 0x24`)
instead of assuming that the encoder accepted the request. A mismatch is logged
explicitly, which is important on images where `h265` is absent from
`/proc/stb/encoder/*/vcodec_choices`.

HLS and RTSP keep complete video-PES boundaries. A bounded, allocation-free
Annex-B header scanner recognizes HEVC IRAP pictures (NAL types 16 through 21)
and can therefore use an IRAP as a decoder join point even when a HiSilicon
driver omitted the MPEG-TS random-access flag. It also recognizes VPS, SPS, and
PPS. If a configuration-only PES is directly adjacent to the IRAP PES, HLS
moves that prefix with the new segment. A VCL picture between configuration and
IRAP breaks the prefix chain, preventing undecodable P/B pictures from being
placed before the segment's random-access picture.

The v9 startup playlist, PCR timing, HTTP worker pool, segment-buffer recycling,
and the H.264 RAI path are unchanged. Useful test markers are:

```text
Started HLS segment ring ... expectedCodec=h265 ... hevcConfigPrefix=1 ...
HLS segment ring found H265/HEVC video pid=0x.... streamType=0x24 requested=h265
HLS HEVC access detection active irapType=19 ...
Stopped HLS segment ring ... codec=h265 expectedCodec=h265 ...
RTSP buffer stats ... codec=h265 nalAccess=... noRai=... nalMalformedPes=...
```

`h265NoRai` greater than zero is not itself an error: it means the new HEVC NAL
fallback was needed. `h265IrapMissingConfig` shows that an IRAP was not preceded
by a complete VPS/SPS/PPS set in the scanned PES prefix; this is a useful encoder
compatibility diagnostic because the playlist intentionally does not claim
`EXT-X-INDEPENDENT-SEGMENTS`.

### HiSilicon sparse-PCR clock and predictive HEVC cuts (v11)

Some HiSilicon HEVC transport streams place one PCR close to each IRAP instead
of repeating PCR every few tens of milliseconds. Measured gaps around 4.2
seconds are valid for this backend; rejecting every forward PCR delta above two
seconds leaves the HLS media clock unchanged and can prevent segment creation.

The HLS PCR clock now treats the MPEG-TS discontinuity flag and non-wrap
backward movement as real resets. A coarse forward delta is checked against the
elapsed GStreamer source timestamp. A monotonic delta that fits the configured
segment target plus playlist headroom is accepted even when several PCR packets
share one appsink timestamp; a larger delta is accepted only when source time
confirms it. Rejected jumps can rebase from a plausible source delta without
moving the clock backwards.

HiSilicon can place the next HEVC IRAP slightly before the four-second segment
target. Waiting until the following IRAP then creates two-GOP segments of seven
to eight seconds. For HEVC only, v11 cuts at the current IRAP when the segment
has reached at least 75 percent of its target and another observed GOP would
overshoot the target. H.264 keeps the v9 target/RAI behavior unchanged.

Useful markers are:

```text
HLS segment clock locked ... timing=source-validated sparsePcrCompatible=1
HLS buffered segment ... clock=pcr cut=predictive-access
Stopped HLS segment ring ... pcrSparseAccepted=... pcrSourceConfirmed=... pcrSourceRebases=... accessGapMax=... targetCuts=... predictiveCuts=...
```

For the built-in target of four seconds, Hisi HEVC segments should normally
follow one IRAP/GOP rather than two. The fixed playlist target remains six
seconds unless a real test still reports a rounded segment duration above six
seconds.


## HiSilicon sparse-PCR AVC predictive cuts (v12)

Some HiSilicon H.264 streams use the same coarse PCR/access cadence as HEVC.
When each access point arrives slightly before the four-second target, waiting
for the next RAI creates invalid seven-to-eight-second segments even though
`EXT-X-TARGETDURATION` remains fixed at six seconds.

v12 extends the v11 prediction to AVC only when both conditions hold:

- at least one forward PCR interval above two seconds was accepted by the
  source-validated sparse-PCR clock, and
- the current access interval is itself above two seconds.

Normal H.264 streams with frequent PCR keep the v9 target/RAI behavior. Hisi
H.264 should instead cut one GOP at roughly 3-4.3 seconds. Useful markers are:

```text
Started HLS segment ring ... predictive=h265|h264-sparse-pcr ...
HLS buffered segment ... codec=h264 ... cut=predictive-h264-sparse-pcr
Stopped HLS segment ring ... predictiveCuts=... h264SparsePredictiveCuts=...
```

With the built-in target of four seconds and playlist target of six seconds,
there should be no repeated `segment duration 7.xxx exceeds fixed playlist
target=6` warnings on the measured HiSilicon AVC stream.

## Embedded immediate HLS startup card (v13)

A cold on-demand encoder needs several seconds before the existing three-live-
segment startup prefill is complete. During that interval v13 serves an embedded
MPEG-TS bootstrap presentation instead of an empty playlist. The card displays
**ENIGMA2 LIVE TV** immediately while the real encoder and HLS ring start in the
background.

The bootstrap is enabled by default and requires no external files, runtime
encoding, or additional process. Four small transport-stream assets are compiled
into the daemon:

- H.264/AAC at 1280x720 and 720x576;
- H.265/AAC at 1280x720 and 720x576.

The nearest profile for the requested codec and resolution is selected. Each
asset contains six independent two-second segments with a static title card and
silent AAC. The playlist initially publishes three segments, then advances by
one segment every two seconds. This gives the client immediate decodable media
without advertising data faster than it can be consumed.

As soon as the unchanged v9/v12a startup condition of three completed real
segments is met, the playlist switches to the live ring. The virtual media
sequence remains monotonic and the first real segment is preceded by
`#EXT-X-DISCONTINUITY`, allowing PCR/PTS, codec parameter, and PID state to be
reset cleanly. The segmenter hot path is unchanged. The first embedded cycle is
served as zero-copy views of read-only binary data; repeated cycles are rebased
as described below.

Useful log markers are:

```text
Started HLS HTTP server ... bootstrap=embedded-ts
Started embedded HLS bootstrap ... text='ENIGMA2 LIVE TV' ...
Started HLS segment ring ... bootstrap=embedded-ts bootstrapAsset=...
HLS bootstrap switched to live ... discontinuity=1
HLS HTTP stats ... bootstrapSegments=...
```

The feature can be disabled for comparison without rebuilding:

```sh
ENIGMA2_LIVE555_HLS_BOOTSTRAP=0
```

Disabling it restores the v12a behavior: the playlist remains empty until the
normal live startup prefill is complete.

## Bootstrap transition hotfix (v13a)

v13a fixes a session-generation race discovered with VLC playlist reloads. A
second bootstrap start could occur after the live ring had already bound itself
to the first generation. Because live publication intentionally requires both
generations to match, the player then remained on **ENIGMA2 LIVE TV** forever
even while real segments accumulated.

Reloads that retain the same active bootstrap asset are ignored while the live
ring is running. A URI change starts a new generation only when its codec or
resolution selects a different embedded asset. The HiSilicon cold-start case
is also handled: up to two leading live segments whose rounded duration exceeds
the fixed playlist target are discarded while the embedded card remains
visible. This avoids publishing a 7-8 second startup segment under
`#EXT-X-TARGETDURATION:6`.

A normal transition logs:

```text
HLS bootstrap switched to live after virtualSequence=... liveSegments=3 discontinuity=1
```

At shutdown, verify:

```text
bootstrapTransition=1
bootstrapRestartsSuppressed>=1
startupOversizedDropped=0..2
```

## Active HLS session reuse

A new client URI, including a new OpenWebif `webtv_session`, no longer starts a
new embedded bootstrap generation while a compatible live segment ring is
already running. Client-only URI values do not necessarily restart the encoder.
Resetting the bootstrap generation in that case leaves the running ring bound
to the previous generation, so the playlist can never become live.

The active generation is now retained whenever the requested codec and
resolution select the same embedded asset. A codec or resolution change that
selects a different asset still starts a new bootstrap generation. Source
restarts bind the new live ring to whichever generation is active.

## Continuous bootstrap timeline

The embedded assets contain 12 seconds of media, while encoder startup can take
longer when three real segments must be collected. Repeating the asset without
adjustment resets its PCR, PTS, and DTS values at virtual segment seven. Although
the playlist previously marked that reset with a discontinuity, Chrome and Edge
can stop at this boundary and require a manual Play action.

Repeated bootstrap segments are now copied on demand and their PCR, PTS, and DTS
timestamps are advanced by 12 seconds per cycle. The bootstrap playlist remains
continuous across asset cycles and reserves its only discontinuity for the
actual bootstrap-to-live transition. The live segmenter and its zero-copy ring
are unaffected.

The startup log identifies this mode with:

```text
bootstrapTimeline=continuous-pcr-pts-dts
```

After a test that lasts beyond the first card cycle, the stop summary should
show `bootstrapRebasedSegments` greater than zero.
