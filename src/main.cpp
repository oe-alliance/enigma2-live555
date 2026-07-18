#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cctype>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <ctime>
#include <cstring>
#include <deque>
#include <iomanip>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <syslog.h>
#include <sys/time.h>
#include <time.h>
#include <sys/types.h>
#include <unistd.h>

#include <gio/gio.h>
#include <gst/gst.h>
#include <gst/app/gstappsink.h>

#include <BasicUsageEnvironment.hh>
#include <liveMedia.hh>
#include <GroupsockHelper.hh>

namespace {

static const char* DBUS_BUS_NAME = "org.enigma2.Live555";
static const char* DBUS_OBJECT_PATH = "/org/enigma2/Live555";
static const char* DBUS_INTERFACE = "org.enigma2.Live555";
static const char* PIPELINE_ENV = "ENIGMA2_LIVE555_PIPELINE";
static const char* USE_TSPARSE_ENV = "ENIGMA2_LIVE555_USE_TSPARSE";
static const char* DIRECT_TS_RTP_ENV = "ENIGMA2_LIVE555_DIRECT_TS_RTP";
static const char* RTSP_VIDEO_ONLY_ENV = "ENIGMA2_LIVE555_RTSP_VIDEO_ONLY";
static const char* VIDEO_ONLY_ENV = "ENIGMA2_LIVE555_VIDEO_ONLY";
static const char* VIDEO_PTS_OFFSET_ENV = "ENIGMA2_LIVE555_VIDEO_PTS_OFFSET_MS";
static const char* HLS_PLAYLIST_DELAY_ENV = "ENIGMA2_LIVE555_HLS_PLAYLIST_DELAY_SEGMENTS";
static const char* HLS_PLAYLIST_SEGMENTS_ENV = "ENIGMA2_LIVE555_HLS_PLAYLIST_SEGMENTS";
static const char* HLS_TARGET_DURATION_ENV = "ENIGMA2_LIVE555_HLS_TARGET_DURATION";
static const char* HLS_PLAYLIST_TARGET_DURATION_ENV = "ENIGMA2_LIVE555_HLS_PLAYLIST_TARGET_DURATION";
static const char* HLS_BOOTSTRAP_ENV = "ENIGMA2_LIVE555_HLS_BOOTSTRAP";
static const char* HLS_EXT_X_START_ENV = "ENIGMA2_LIVE555_HLS_EXT_X_START";
static const char* DREAM_VIDEO_ENCODER = "/dev/venc0";
static const char* DREAM_AUDIO_ENCODER = "/dev/aenc0";
static const char* CLASSIC_ENCODER_LOCK_FILE = "/tmp/enigma2-classic-transcoding.lock";
static const unsigned DEFAULT_RTSP_PORT = 5554;
static const unsigned DEFAULT_HLS_PORT = 8090;
static const size_t TS_PACKET_SIZE = 188;
static const size_t TS_RTP_CHUNK_SIZE = 7 * TS_PACKET_SIZE;
static const size_t RTSP_BUFFER_MAX_FRAMES = 256;
static const size_t RTSP_BUFFER_MAX_BYTES = 16 * 1024 * 1024;
static const guint RTSP_APPSINK_MAX_BUFFERS = 64;
static const time_t GST_STATS_LOG_INTERVAL_SECONDS = 30;
static const int64_t RTSP_FALLBACK_POLL_US = 10000;
static const unsigned RTSP_UDP_SEND_BUFFER_BYTES = 256 * 1024;
// Keep periodic INFO logging out of GstAppSink's streaming callback. daemonLog()
// performs synchronous file, syslog, and GLib logging, which is too expensive
// for a low-resource STB hot path. Slow-path warnings remain enabled.
static const time_t HLS_APPSINK_STATS_LOG_INTERVAL_SECONDS = 0;
static const char* LIVE_QUEUE = "queue max-size-buffers=0 max-size-bytes=0 max-size-time=5000000000";
static const char* RTSP_STOP_DELAY_ENV = "ENIGMA2_LIVE555_RTSP_STOP_DELAY_MS";
static const int64_t DEFAULT_RTSP_SOURCE_STOP_DELAY_US = 30000000;
static const long MAX_RTSP_SOURCE_STOP_DELAY_MS = 600000;
// Stable built-in HLS defaults. /etc/default/enigma2-live555 is optional and
// only needed when an operator deliberately wants to override these values.
static const unsigned DEFAULT_HLS_TARGET_DURATION_SECONDS = 4;
static const long DEFAULT_HLS_PLAYLIST_DELAY_SEGMENTS = 2;
static const unsigned DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS = 6;
static const long MAX_HLS_PLAYLIST_DELAY_SEGMENTS = 4;
static const long MIN_HLS_TARGET_DURATION_SECONDS = 2;
static const long MAX_HLS_TARGET_DURATION_SECONDS = 10;
static const long MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS = 30;
static const unsigned HLS_PLAYLIST_TARGET_HEADROOM_SECONDS =
  DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS - DEFAULT_HLS_TARGET_DURATION_SECONDS;
static_assert(DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS >= DEFAULT_HLS_TARGET_DURATION_SECONDS,
  "HLS playlist target duration must not be below the segment target duration");
static const size_t DEFAULT_HLS_PLAYLIST_SEGMENTS = 5;
static const size_t HLS_MAX_BUFFERED_SEGMENTS = 16;
// A live client needs several completed segments in its first usable
// playlist. Publishing only one old segment while hiding two newer ones
// leaves the player with no downloadable reserve and commonly causes a
// visible stop at the first segment transition. Three completed segments
// keep the existing default delay of two segments as a startup prefill
// (delay + current segment), rather than permanently hiding completed data.
static const size_t HLS_MIN_STARTUP_PREFILL_SEGMENTS = 3;
static const unsigned HLS_PREFERRED_START_TARGET_DURATIONS = 3;
static const long HLS_HTTP_SLOW_RESPONSE_MS = 2000;
static const unsigned HLS_HTTP_WORKER_COUNT = 2;
static const size_t HLS_HTTP_MAX_PENDING_CLIENTS = 32;
static const size_t HLS_HTTP_MAX_REQUEST_BYTES = 16 * 1024;
static const long HLS_EXPLICIT_STOP_WAIT_MS = 5000;
// Log the first completed segment before delayed playback becomes visible,
// but do not perform periodic synchronous INFO logging in the streaming thread.
static const unsigned HLS_SEGMENT_LOG_FIRST = 1;
static const unsigned HLS_SEGMENT_LOG_INTERVAL = 0;
// An embedded, codec-matched MPEG-TS logo timeline is published immediately
// while the real HLS ring fills. Three 2-second segments provide an initial
// six-second download reserve; the six-segment asset loops with an explicit
// discontinuity until live media is ready.
static const unsigned HLS_BOOTSTRAP_INITIAL_SEGMENTS = 3;
static const int64_t HLS_BOOTSTRAP_PUBLISH_INTERVAL_US = 2000000LL;
static const uint64_t HLS_MAX_OVERSIZED_STARTUP_DISCARDS = 2;

static bool sequenceHitsInterval(unsigned sequence, unsigned interval) {
  return interval != 0 && sequence % interval == 0;
}
static const long HLS_PUSH_SLOW_MS = 100;
static const size_t HLS_START_CANDIDATE_MAX_BYTES = 4 * 1024 * 1024;
// Only NAL headers at the beginning of a video PES are needed to identify
// HEVC VPS/SPS/PPS and an IRAP picture. Stop after the first VCL NAL (normal
// case) or this conservative cap, so H.265 support does not turn into a full
// elementary-stream parser in the appsink hot path.
static const size_t VIDEO_PES_NAL_SCAN_MAX_BYTES = 64 * 1024;
// Most DVB encoders stamp PCR frequently, but some HiSilicon/HEVC backends
// emit it only near each GOP/IRAP. A forward PCR delta is therefore validated
// against elapsed GStreamer source time rather than rejected solely because it
// exceeds two seconds. The absolute cap protects against a corrupt 27 MHz value.
static const int64_t HLS_PCR_FAST_CADENCE_MAX_US = 2000000LL;
static const int64_t HLS_PCR_SOURCE_TOLERANCE_MIN_US = 1000000LL;
static const int64_t HLS_PCR_SOURCE_TOLERANCE_MAX_US = 5000000LL;
static const int64_t HLS_PCR_ABSOLUTE_MAX_FORWARD_US = 60000000LL;
// If an access point is already close to the requested segment target and one
// more observed GOP would overshoot it, cut now. This mirrors the predictive
// intent of Live555's timed segmenter. It is always enabled for HEVC, and for
// AVC only when the current access interval is backed by an accepted sparse
// PCR interval. Normal AVC streams with frequent PCR keep the proven v9 path.
static const unsigned HLS_PREDICTIVE_CUT_MIN_PERCENT = 75;
static EventLoopWatchVariable g_stopEventLoop;

static void handleStopSignal(int /*signal*/) {
  g_stopEventLoop = 1;
}

static int64_t monotonicNowUs() {
  struct timespec now;
  if (::clock_gettime(CLOCK_MONOTONIC, &now) != 0) return 0;
  return static_cast<int64_t>(now.tv_sec) * 1000000LL + now.tv_nsec / 1000LL;
}

static bool hlsBootstrapEnabled() {
  const char* value = std::getenv(HLS_BOOTSTRAP_ENV);
  if (!value || !*value) return true;
  std::string normalized(value);
  std::transform(normalized.begin(), normalized.end(), normalized.begin(),
    [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return normalized != "0" && normalized != "false" && normalized != "no" && normalized != "off";
}

static bool hlsExtXStartEnabled() {
  const char* value = std::getenv(HLS_EXT_X_START_ENV);
  if (!value || !*value) return false;
  std::string normalized(value);
  std::transform(normalized.begin(), normalized.end(), normalized.begin(),
    [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return normalized != "0" && normalized != "false" && normalized != "no" && normalized != "off";
}

static void daemonLog(int priority, const char* format, ...) {
  char buffer[2048];
  va_list args;
  va_start(args, format);
  std::vsnprintf(buffer, sizeof(buffer), format, args);
  va_end(args);

  FILE* file = std::fopen("/tmp/enigma2-live555.log", "a");
  if (file) {
    time_t now = std::time(NULL);
    struct tm tmNow;
    char timestamp[64];
    if (localtime_r(&now, &tmNow)) {
      std::strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", &tmNow);
    } else {
      std::snprintf(timestamp, sizeof(timestamp), "time-unknown");
    }
    const char* level = priority <= LOG_ERR ? "E" : (priority <= LOG_WARNING ? "W" : "I");
    std::fprintf(file, "%s %s %s\n", timestamp, level, buffer);
    std::fclose(file);
  }

  syslog(priority, "%s", buffer);
  if (priority <= LOG_WARNING) {
    g_warning("%s", buffer);
  } else {
    g_message("%s", buffer);
  }
}

static int64_t rtspSourceStopDelayUs() {
  const char* value = std::getenv(RTSP_STOP_DELAY_ENV);
  if (!value || !*value) {
    return DEFAULT_RTSP_SOURCE_STOP_DELAY_US;
  }

  char* end = NULL;
  errno = 0;
  long delayMs = std::strtol(value, &end, 10);
  if (errno || end == value || *end || delayMs < 0) {
    daemonLog(LOG_WARNING, "Ignoring invalid %s='%s'", RTSP_STOP_DELAY_ENV, value);
    return DEFAULT_RTSP_SOURCE_STOP_DELAY_US;
  }
  if (delayMs > MAX_RTSP_SOURCE_STOP_DELAY_MS) {
    daemonLog(LOG_WARNING, "Clamping %s=%ld to %ld ms", RTSP_STOP_DELAY_ENV, delayMs, MAX_RTSP_SOURCE_STOP_DELAY_MS);
    delayMs = MAX_RTSP_SOURCE_STOP_DELAY_MS;
  }
  return static_cast<int64_t>(delayMs) * 1000;
}

enum {
  SOURCE_STATE_DISABLED = 0,
  SOURCE_STATE_RUNNING = 1,
};

enum {
  SERVER_STATE_DISABLED = 0,
  SERVER_STATE_IDLE = 1,
  SERVER_STATE_RUNNING = 2,
};

enum {
  UPSTREAM_STATE_DISABLED = 0,
};

struct Settings;

typedef void (*UriParametersCallback)(const char* parameters, void* userData);
typedef bool (*RtspClientStartCallback)(unsigned clientSessionId, const char* client, void* userData);
typedef void (*RtspClientStopCallback)(unsigned clientSessionId, const char* client, void* userData);
typedef void (*HlsClientCountCallback)(int count, const char* client, void* userData);
typedef bool (*HlsExplicitStopCallback)(const char* client, void* userData);

static GstElement* getElementByName(GstElement* pipeline, const char* first, const char* second = NULL) {
  if (!pipeline) return NULL;
  GstElement* element = gst_bin_get_by_name(GST_BIN(pipeline), first);
  if (!element && second) element = gst_bin_get_by_name(GST_BIN(pipeline), second);
  return element;
}

static bool gstElementAvailable(const char* name) {
  GstElementFactory* factory = gst_element_factory_find(name);
  if (!factory) return false;
  gst_object_unref(factory);
  return true;
}

static std::string sanitizeName(const std::string& value, const char* defaultName) {
  std::string out;
  for (std::string::const_iterator it = value.begin(); it != value.end(); ++it) {
    char c = *it;
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
      out += c;
    } else if (c == '.' && !out.empty()) {
      out += c;
    } else if (c == '/') {
      continue;
    } else {
      out += '_';
    }
  }
  if (out.empty() || out == "." || out == "..") return defaultName;
  return out;
}

static bool pathExists(const char* path) {
  struct stat st;
  return path && ::stat(path, &st) == 0;
}

static long hlsPlaylistDelaySegments() {
  const char* value = std::getenv(HLS_PLAYLIST_DELAY_ENV);
  if (!value || !*value) return DEFAULT_HLS_PLAYLIST_DELAY_SEGMENTS;
  char* end = NULL;
  long delay = std::strtol(value, &end, 10);
  if (!end || *end || delay < 0) {
    daemonLog(LOG_WARNING, "Ignoring invalid %s='%s'", HLS_PLAYLIST_DELAY_ENV, value);
    return DEFAULT_HLS_PLAYLIST_DELAY_SEGMENTS;
  }
  if (delay > MAX_HLS_PLAYLIST_DELAY_SEGMENTS) {
    daemonLog(LOG_WARNING, "Clamping %s=%ld to %ld", HLS_PLAYLIST_DELAY_ENV, delay, MAX_HLS_PLAYLIST_DELAY_SEGMENTS);
    delay = MAX_HLS_PLAYLIST_DELAY_SEGMENTS;
  }
  return delay;
}

static size_t hlsPlaylistSegments() {
  const char* value = std::getenv(HLS_PLAYLIST_SEGMENTS_ENV);
  if (!value || !*value) return DEFAULT_HLS_PLAYLIST_SEGMENTS;
  char* end = NULL;
  errno = 0;
  long segments = std::strtol(value, &end, 10);
  if (errno || end == value || *end || segments < 1) {
    daemonLog(LOG_WARNING, "Ignoring invalid %s='%s'", HLS_PLAYLIST_SEGMENTS_ENV, value);
    return DEFAULT_HLS_PLAYLIST_SEGMENTS;
  }
  if (segments > static_cast<long>(HLS_MAX_BUFFERED_SEGMENTS)) {
    daemonLog(LOG_WARNING, "Clamping %s=%ld to %u",
      HLS_PLAYLIST_SEGMENTS_ENV, segments, static_cast<unsigned>(HLS_MAX_BUFFERED_SEGMENTS));
    segments = static_cast<long>(HLS_MAX_BUFFERED_SEGMENTS);
  }
  return static_cast<size_t>(segments);
}

static unsigned hlsTargetDurationSeconds() {
  const char* value = std::getenv(HLS_TARGET_DURATION_ENV);
  if (!value || !*value) return DEFAULT_HLS_TARGET_DURATION_SECONDS;
  char* end = NULL;
  errno = 0;
  long duration = std::strtol(value, &end, 10);
  if (errno || !end || *end || duration < MIN_HLS_TARGET_DURATION_SECONDS) {
    daemonLog(LOG_WARNING, "Ignoring invalid %s='%s'", HLS_TARGET_DURATION_ENV, value);
    return DEFAULT_HLS_TARGET_DURATION_SECONDS;
  }
  if (duration > MAX_HLS_TARGET_DURATION_SECONDS) {
    daemonLog(LOG_WARNING, "Clamping %s=%ld to %ld", HLS_TARGET_DURATION_ENV, duration, MAX_HLS_TARGET_DURATION_SECONDS);
    duration = MAX_HLS_TARGET_DURATION_SECONDS;
  }
  return static_cast<unsigned>(duration);
}

static unsigned hlsPlaylistTargetDurationSeconds(unsigned segmentTargetDuration) {
  unsigned fallback = segmentTargetDuration + HLS_PLAYLIST_TARGET_HEADROOM_SECONDS;
  if (fallback > static_cast<unsigned>(MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS)) {
    fallback = static_cast<unsigned>(MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS);
  }

  const char* value = std::getenv(HLS_PLAYLIST_TARGET_DURATION_ENV);
  if (!value || !*value) return fallback;

  char* end = NULL;
  errno = 0;
  long duration = std::strtol(value, &end, 10);
  if (errno || end == value || *end || duration < static_cast<long>(segmentTargetDuration)) {
    daemonLog(LOG_WARNING, "Ignoring invalid %s='%s' (must be at least segment target %u)",
      HLS_PLAYLIST_TARGET_DURATION_ENV, value, segmentTargetDuration);
    return fallback;
  }
  if (duration > MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS) {
    daemonLog(LOG_WARNING, "Clamping %s=%ld to %ld",
      HLS_PLAYLIST_TARGET_DURATION_ENV, duration, MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS);
    duration = MAX_HLS_PLAYLIST_TARGET_DURATION_SECONDS;
  }
  return static_cast<unsigned>(duration);
}

static size_t tsPayloadOffset(const unsigned char* packet) {
  if (!packet || packet[0] != 0x47) return static_cast<size_t>(-1);
  uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
  if (adaptationControl == 0 || adaptationControl == 2) return static_cast<size_t>(-1);
  size_t payload = 4;
  if (adaptationControl == 3) {
    payload += 1 + packet[payload];
    if (payload >= TS_PACKET_SIZE) return static_cast<size_t>(-1);
  }
  return payload;
}

static bool tsPacketHasRandomAccessIndicator(const unsigned char* packet) {
  if (!packet || packet[0] != 0x47) return false;
  uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
  if (adaptationControl != 3) return false;
  uint8_t length = packet[4];
  if (!length) return false;
  return (packet[5] & 0x40) != 0;
}

static bool tsPacketHasDiscontinuityIndicator(const unsigned char* packet) {
  if (!packet || packet[0] != 0x47) return false;
  const uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
  if (adaptationControl != 2 && adaptationControl != 3) return false;
  const uint8_t length = packet[4];
  return length > 0 && length <= 183 && (packet[5] & 0x80) != 0;
}

static bool tsPacketPcr27(const unsigned char* packet, uint64_t& pcr27) {
  if (!packet || packet[0] != 0x47) return false;
  const uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
  if (adaptationControl != 2 && adaptationControl != 3) return false;
  const uint8_t adaptationLength = packet[4];
  if (adaptationLength < 7 || adaptationLength > 183 || (packet[5] & 0x10) == 0) return false;

  const uint64_t pcrBase =
    (static_cast<uint64_t>(packet[6]) << 25) |
    (static_cast<uint64_t>(packet[7]) << 17) |
    (static_cast<uint64_t>(packet[8]) << 9) |
    (static_cast<uint64_t>(packet[9]) << 1) |
    (static_cast<uint64_t>(packet[10]) >> 7);
  const uint64_t pcrExtension =
    static_cast<uint64_t>(((packet[10] & 0x01) << 8) | packet[11]);
  pcr27 = pcrBase * 300ULL + pcrExtension;
  return true;
}

static uint16_t tsPacketPid(const unsigned char* packet) {
  return static_cast<uint16_t>(((packet[1] & 0x1f) << 8) | packet[2]);
}

static bool tsPacketPayloadUnitStart(const unsigned char* packet) {
  return packet && packet[0] == 0x47 && (packet[1] & 0x40) != 0;
}

enum class TsVideoCodec {
  Unknown = 0,
  H264,
  H265,
};

static const char* tsVideoCodecName(TsVideoCodec codec) {
  switch (codec) {
    case TsVideoCodec::H264: return "h264";
    case TsVideoCodec::H265: return "h265";
    default: return "unknown";
  }
}

static TsVideoCodec tsVideoCodecFromName(const std::string& codec) {
  return codec == "h265" || codec == "hevc" ? TsVideoCodec::H265 : TsVideoCodec::H264;
}

static uint8_t tsVideoRequiredConfigMask(TsVideoCodec codec) {
  // H.264: SPS + PPS. H.265: VPS + SPS + PPS.
  return codec == TsVideoCodec::H265 ? 0x07 : codec == TsVideoCodec::H264 ? 0x03 : 0x00;
}

static bool tsVideoConfigComplete(TsVideoCodec codec, uint8_t mask) {
  const uint8_t required = tsVideoRequiredConfigMask(codec);
  return required != 0 && (mask & required) == required;
}

struct EmbeddedBootstrapAsset {
  const char* id;
  TsVideoCodec codec;
  int width;
  int height;
  const unsigned char* data;
  size_t dataSize;
  const uint32_t* offsets;
  const uint32_t* sizes;
  const uint32_t* durationsUs;
  size_t segmentCount;
};

#include "bootstrap_segments.inc"

static const uint64_t MPEG_TS_TIMESTAMP_MODULUS = 1ULL << 33;

static uint64_t readPesTimestamp90k(const unsigned char* data) {
  return (static_cast<uint64_t>(data[0] & 0x0e) << 29) |
    (static_cast<uint64_t>(data[1]) << 22) |
    (static_cast<uint64_t>(data[2] & 0xfe) << 14) |
    (static_cast<uint64_t>(data[3]) << 7) |
    static_cast<uint64_t>((data[4] & 0xfe) >> 1);
}

static void writePesTimestamp90k(unsigned char* data, uint64_t value) {
  value %= MPEG_TS_TIMESTAMP_MODULUS;
  data[0] = static_cast<unsigned char>((data[0] & 0xf1) | ((value >> 29) & 0x0e));
  data[1] = static_cast<unsigned char>((value >> 22) & 0xff);
  data[2] = static_cast<unsigned char>(((value >> 14) & 0xfe) | 0x01);
  data[3] = static_cast<unsigned char>((value >> 7) & 0xff);
  data[4] = static_cast<unsigned char>(((value << 1) & 0xfe) | 0x01);
}

static void rebasePesTimestamp90k(unsigned char* data, uint64_t offset90k) {
  writePesTimestamp90k(data,
    (readPesTimestamp90k(data) + offset90k) % MPEG_TS_TIMESTAMP_MODULUS);
}

static void rebasePcr90k(unsigned char* data, uint64_t offset90k) {
  const uint64_t pcrModulus = MPEG_TS_TIMESTAMP_MODULUS * 300ULL;
  const uint64_t base =
    (static_cast<uint64_t>(data[0]) << 25) |
    (static_cast<uint64_t>(data[1]) << 17) |
    (static_cast<uint64_t>(data[2]) << 9) |
    (static_cast<uint64_t>(data[3]) << 1) |
    static_cast<uint64_t>(data[4] >> 7);
  const uint64_t extension =
    (static_cast<uint64_t>(data[4] & 0x01) << 8) |
    static_cast<uint64_t>(data[5]);
  const uint64_t rebased =
    (base * 300ULL + extension + (offset90k % MPEG_TS_TIMESTAMP_MODULUS) * 300ULL) %
    pcrModulus;
  const uint64_t rebasedBase = rebased / 300ULL;
  const uint16_t rebasedExtension = static_cast<uint16_t>(rebased % 300ULL);

  data[0] = static_cast<unsigned char>((rebasedBase >> 25) & 0xff);
  data[1] = static_cast<unsigned char>((rebasedBase >> 17) & 0xff);
  data[2] = static_cast<unsigned char>((rebasedBase >> 9) & 0xff);
  data[3] = static_cast<unsigned char>((rebasedBase >> 1) & 0xff);
  data[4] = static_cast<unsigned char>(((rebasedBase & 0x01) << 7) |
    (data[4] & 0x7e) | ((rebasedExtension >> 8) & 0x01));
  data[5] = static_cast<unsigned char>(rebasedExtension & 0xff);
}

static void rebaseBootstrapSegment(std::vector<unsigned char>& data, uint64_t offset90k) {
  if (!offset90k) return;
  for (size_t offset = 0; offset + TS_PACKET_SIZE <= data.size(); offset += TS_PACKET_SIZE) {
    unsigned char* packet = &data[offset];
    if (packet[0] != 0x47) continue;

    if ((packet[3] & 0x20) && packet[4] >= 1 &&
        static_cast<size_t>(5 + packet[4]) <= TS_PACKET_SIZE) {
      const unsigned char flags = packet[5];
      size_t clockOffset = 6;
      const size_t adaptationEnd = static_cast<size_t>(5 + packet[4]);
      if ((flags & 0x10) && clockOffset + 6 <= adaptationEnd) {
        rebasePcr90k(packet + clockOffset, offset90k);
        clockOffset += 6;
      }
      if ((flags & 0x08) && clockOffset + 6 <= adaptationEnd) {
        rebasePcr90k(packet + clockOffset, offset90k);
      }
    }

    if (!tsPacketPayloadUnitStart(packet)) continue;
    const size_t payload = tsPayloadOffset(packet);
    if (payload == static_cast<size_t>(-1) || payload + 14 > TS_PACKET_SIZE ||
        packet[payload] != 0x00 || packet[payload + 1] != 0x00 ||
        packet[payload + 2] != 0x01 || (packet[payload + 6] & 0xc0) != 0x80) {
      continue;
    }
    const unsigned ptsDtsFlags = (packet[payload + 7] >> 6) & 0x03;
    if (ptsDtsFlags == 0x02 || ptsDtsFlags == 0x03) {
      rebasePesTimestamp90k(packet + payload + 9, offset90k);
    }
    if (ptsDtsFlags == 0x03 && payload + 19 <= TS_PACKET_SIZE) {
      rebasePesTimestamp90k(packet + payload + 14, offset90k);
    }
  }
}

static const EmbeddedBootstrapAsset* selectBootstrapAsset(TsVideoCodec codec, int width, int height) {
  if (width <= 0) width = 1280;
  if (height <= 0) height = 720;
  const EmbeddedBootstrapAsset* best = NULL;
  long bestDistance = 0;
  for (size_t i = 0; i < kEmbeddedBootstrapAssetCount; ++i) {
    const EmbeddedBootstrapAsset& asset = kEmbeddedBootstrapAssets[i];
    if (asset.codec != codec) continue;
    const long distance = std::labs(static_cast<long>(asset.width) - width) +
      std::labs(static_cast<long>(asset.height) - height);
    if (!best || distance < bestDistance) {
      best = &asset;
      bestDistance = distance;
    }
  }
  return best;
}

static bool parsePatPmtPid(const unsigned char* packet, uint16_t& pmtPid) {
  if (!packet || packet[0] != 0x47 || tsPacketPid(packet) != 0x0000 || !(packet[1] & 0x40)) return false;
  size_t payload = tsPayloadOffset(packet);
  if (payload == static_cast<size_t>(-1) || payload + 12 >= TS_PACKET_SIZE) return false;
  uint8_t pointer = packet[payload++];
  payload += pointer;
  if (payload + 12 >= TS_PACKET_SIZE || packet[payload] != 0x00) return false;
  uint16_t sectionLength = static_cast<uint16_t>(((packet[payload + 1] & 0x0f) << 8) | packet[payload + 2]);
  size_t sectionEnd = payload + 3 + sectionLength;
  if (sectionEnd > TS_PACKET_SIZE || sectionEnd < payload + 12) return false;
  size_t program = payload + 8;
  size_t programEnd = sectionEnd - 4;
  while (program + 4 <= programEnd) {
    uint16_t programNumber = static_cast<uint16_t>((packet[program] << 8) | packet[program + 1]);
    if (programNumber != 0) {
      pmtPid = static_cast<uint16_t>(((packet[program + 2] & 0x1f) << 8) | packet[program + 3]);
      return true;
    }
    program += 4;
  }
  return false;
}

static bool parsePmtVideoInfo(const unsigned char* packet, uint16_t expectedPmtPid,
                              uint16_t& videoPid, TsVideoCodec& videoCodec) {
  if (!packet || packet[0] != 0x47 || tsPacketPid(packet) != expectedPmtPid || !(packet[1] & 0x40)) return false;
  size_t payload = tsPayloadOffset(packet);
  if (payload == static_cast<size_t>(-1) || payload + 16 >= TS_PACKET_SIZE) return false;
  uint8_t pointer = packet[payload++];
  payload += pointer;
  if (payload + 16 >= TS_PACKET_SIZE || packet[payload] != 0x02) return false;
  uint16_t sectionLength = static_cast<uint16_t>(((packet[payload + 1] & 0x0f) << 8) | packet[payload + 2]);
  size_t sectionEnd = payload + 3 + sectionLength;
  if (sectionEnd > TS_PACKET_SIZE || sectionEnd < payload + 16) return false;
  uint16_t programInfoLength = static_cast<uint16_t>(((packet[payload + 10] & 0x0f) << 8) | packet[payload + 11]);
  size_t es = payload + 12 + programInfoLength;
  size_t esEnd = sectionEnd - 4;
  while (es + 5 <= esEnd) {
    uint8_t streamType = packet[es];
    uint16_t elementaryPid = static_cast<uint16_t>(((packet[es + 1] & 0x1f) << 8) | packet[es + 2]);
    uint16_t esInfoLength = static_cast<uint16_t>(((packet[es + 3] & 0x0f) << 8) | packet[es + 4]);
    if (streamType == 0x1b || streamType == 0x24) {
      videoPid = elementaryPid;
      videoCodec = streamType == 0x24 ? TsVideoCodec::H265 : TsVideoCodec::H264;
      return true;
    }
    es += 5 + esInfoLength;
  }
  return false;
}

struct VideoPesScanUpdate {
  uint8_t newConfigMask = 0;
  bool newRandomAccess = false;
  uint8_t randomAccessNalType = 0xff;
};

// Lightweight Annex-B NAL header scanner for MPEG-TS video PES packets. It
// skips the PES header, recognizes start codes across TS packet boundaries,
// and stops after the first VCL NAL. No frame payload is copied or decoded.
class VideoPesNalScanner {
public:
  VideoPesNalScanner() {
    reset(TsVideoCodec::Unknown);
  }

  void reset(TsVideoCodec codec) {
    m_codec = codec;
    m_malformedPes = 0;
    beginPes();
  }

  void setCodec(TsVideoCodec codec) {
    if (m_codec == codec) return;
    m_codec = codec;
    beginPes();
  }

  void beginPes() {
    m_inPes = true;
    m_payloadStarted = false;
    m_headerSize = 0;
    m_headerTarget = 0;
    m_zeroCount = 0;
    m_expectNalHeader = false;
    m_done = false;
    m_scannedBytes = 0;
    m_pesConfigMask = 0;
    m_pesHasVcl = false;
    m_pesRandomAccess = false;
    m_randomAccessNalType = 0xff;
  }

  VideoPesScanUpdate feedTsPacket(const unsigned char* packet) {
    VideoPesScanUpdate update;
    if (!m_inPes || m_codec == TsVideoCodec::Unknown || !packet || packet[0] != 0x47 || m_done) {
      return update;
    }
    const size_t payload = tsPayloadOffset(packet);
    if (payload == static_cast<size_t>(-1) || payload >= TS_PACKET_SIZE) return update;

    const uint8_t beforeMask = m_pesConfigMask;
    const bool beforeRandom = m_pesRandomAccess;
    feedBytes(packet + payload, TS_PACKET_SIZE - payload);
    update.newConfigMask = static_cast<uint8_t>(m_pesConfigMask & ~beforeMask);
    update.newRandomAccess = !beforeRandom && m_pesRandomAccess;
    if (update.newRandomAccess) update.randomAccessNalType = m_randomAccessNalType;
    return update;
  }

  uint8_t pesConfigMask() const { return m_pesConfigMask; }
  bool pesHasVcl() const { return m_pesHasVcl; }
  bool pesRandomAccess() const { return m_pesRandomAccess; }
  uint64_t malformedPes() const { return m_malformedPes; }

private:
  void feedBytes(const unsigned char* data, size_t size) {
    size_t offset = 0;
    while (offset < size && !m_payloadStarted) {
      if (m_headerSize >= sizeof(m_header)) {
        ++m_malformedPes;
        m_payloadStarted = true;
        break;
      }
      m_header[m_headerSize++] = data[offset++];
      if (m_headerSize >= 9 && m_headerTarget == 0) {
        if (m_header[0] == 0x00 && m_header[1] == 0x00 && m_header[2] == 0x01) {
          m_headerTarget = 9 + static_cast<size_t>(m_header[8]);
          if (m_headerTarget > sizeof(m_header)) {
            ++m_malformedPes;
            m_headerTarget = sizeof(m_header);
          }
        } else {
          // Unexpected PES framing. Fall back to scanning the bytes already
          // collected, which still permits Annex-B data without a PES header.
          ++m_malformedPes;
          m_payloadStarted = true;
          scanElementaryBytes(m_header, m_headerSize);
          break;
        }
      }
      if (m_headerTarget != 0 && m_headerSize >= m_headerTarget) {
        m_payloadStarted = true;
      }
    }
    if (offset < size && !m_done) scanElementaryBytes(data + offset, size - offset);
  }

  void scanElementaryBytes(const unsigned char* data, size_t size) {
    for (size_t i = 0; i < size && !m_done; ++i) {
      if (++m_scannedBytes > VIDEO_PES_NAL_SCAN_MAX_BYTES) {
        m_done = true;
        break;
      }
      const uint8_t byte = data[i];
      if (m_expectNalHeader) {
        m_expectNalHeader = false;
        m_zeroCount = 0;
        handleNalHeader(byte);
        continue;
      }
      if (byte == 0x00) {
        if (m_zeroCount < 3) ++m_zeroCount;
      } else if (byte == 0x01 && m_zeroCount >= 2) {
        m_expectNalHeader = true;
        m_zeroCount = 0;
      } else {
        m_zeroCount = 0;
      }
    }
  }

  void handleNalHeader(uint8_t firstByte) {
    if (m_codec == TsVideoCodec::H264) {
      const uint8_t nalType = static_cast<uint8_t>(firstByte & 0x1f);
      if (nalType == 7) m_pesConfigMask |= 0x01;      // SPS
      else if (nalType == 8) m_pesConfigMask |= 0x02; // PPS
      if (nalType >= 1 && nalType <= 5) {
        m_pesHasVcl = true;
        if (nalType == 5) {
          m_pesRandomAccess = true;
          m_randomAccessNalType = nalType;
        }
        m_done = true;
      }
      return;
    }

    if (m_codec == TsVideoCodec::H265) {
      const uint8_t nalType = static_cast<uint8_t>((firstByte & 0x7e) >> 1);
      if (nalType == 32) m_pesConfigMask |= 0x01;      // VPS
      else if (nalType == 33) m_pesConfigMask |= 0x02; // SPS
      else if (nalType == 34) m_pesConfigMask |= 0x04; // PPS
      if (nalType <= 31) {
        m_pesHasVcl = true;
        // BLA (16-18), IDR (19-20), and CRA (21) are HEVC IRAP pictures.
        if (nalType >= 16 && nalType <= 21) {
          m_pesRandomAccess = true;
          m_randomAccessNalType = nalType;
        }
        m_done = true;
      }
    }
  }

  TsVideoCodec m_codec = TsVideoCodec::Unknown;
  bool m_inPes = false;
  bool m_payloadStarted = false;
  unsigned char m_header[264];
  size_t m_headerSize = 0;
  size_t m_headerTarget = 0;
  unsigned m_zeroCount = 0;
  bool m_expectNalHeader = false;
  bool m_done = false;
  size_t m_scannedBytes = 0;
  uint8_t m_pesConfigMask = 0;
  bool m_pesHasVcl = false;
  bool m_pesRandomAccess = false;
  uint8_t m_randomAccessNalType = 0xff;
  uint64_t m_malformedPes = 0;
};

static bool parsePmtPcrPid(const unsigned char* packet, uint16_t expectedPmtPid, uint16_t& pcrPid) {
  if (!packet || packet[0] != 0x47 || tsPacketPid(packet) != expectedPmtPid || !(packet[1] & 0x40)) return false;
  size_t payload = tsPayloadOffset(packet);
  if (payload == static_cast<size_t>(-1) || payload + 12 >= TS_PACKET_SIZE) return false;
  uint8_t pointer = packet[payload++];
  payload += pointer;
  if (payload + 12 >= TS_PACKET_SIZE || packet[payload] != 0x02) return false;
  uint16_t sectionLength = static_cast<uint16_t>(((packet[payload + 1] & 0x0f) << 8) | packet[payload + 2]);
  size_t sectionEnd = payload + 3 + sectionLength;
  if (sectionEnd > TS_PACKET_SIZE || sectionEnd < payload + 12) return false;
  pcrPid = static_cast<uint16_t>(((packet[payload + 8] & 0x1f) << 8) | packet[payload + 9]);
  return pcrPid != 0x1fff;
}

static std::string hlsPlaylistName(const Settings& settings);

struct Settings {
  bool rtspEnabled = false;
  bool hlsEnabled = false;
  std::string rtspPath = "stream";
  std::string hlsPath = "stream";
  std::string rtspUser;
  std::string rtspPassword;
  std::string hlsUser;
  std::string hlsPassword;
  unsigned rtspPort = DEFAULT_RTSP_PORT;
  unsigned hlsPort = DEFAULT_HLS_PORT;
  int inputMode = 0;
  int encoderIndex = -1;
  int audioBitrate = 96;
  int videoBitrate = 1500;
  std::string videoCodec = "h264";
  bool autoBitrate = false;
  int width = 720;
  int height = 576;
  int framerate = 23;
  int aspectRatio = 2;
  int interlaced = 0;
  int gopLength = 0;
  bool gopOnSceneChange = false;
  bool openGOP = false;
  int bFrames = 0;
  int pFrames = 4;
  int slices = 0;
  int level = 7;
  int profile = 0;
  std::string serviceRef;
  std::string uriParameters;
};

static bool sourceSettingsEqual(const Settings& left, const Settings& right, bool dreamSourceBackend, bool withHlsBranch) {
  if (dreamSourceBackend && left.inputMode != right.inputMode) return false;
  if (left.audioBitrate != right.audioBitrate) return false;
  if (left.videoBitrate != right.videoBitrate) return false;
  if (left.videoCodec != right.videoCodec) return false;
  if (left.width != right.width) return false;
  if (left.height != right.height) return false;
  if (left.framerate != right.framerate) return false;
  if (left.aspectRatio != right.aspectRatio) return false;
  if (left.interlaced != right.interlaced) return false;

  if (dreamSourceBackend) {
    if (left.gopLength != right.gopLength) return false;
    if (left.gopOnSceneChange != right.gopOnSceneChange) return false;
    if (left.openGOP != right.openGOP) return false;
    if (left.bFrames != right.bFrames) return false;
    if (left.pFrames != right.pFrames) return false;
    if (left.slices != right.slices) return false;
    if (left.level != right.level) return false;
    if (left.profile != right.profile) return false;
    if (withHlsBranch && left.hlsPath != right.hlsPath) return false;
  } else {
    if (left.encoderIndex != right.encoderIndex) return false;
    if (left.serviceRef != right.serviceRef) return false;
  }
  return true;
}

static bool rtspServerSettingsEqual(const Settings& left, const Settings& right) {
  return left.rtspPath == right.rtspPath &&
         left.rtspUser == right.rtspUser &&
         left.rtspPassword == right.rtspPassword &&
         left.rtspPort == right.rtspPort;
}

static bool hlsServerSettingsEqual(const Settings& left, const Settings& right) {
  return left.hlsPath == right.hlsPath &&
         left.hlsUser == right.hlsUser &&
         left.hlsPassword == right.hlsPassword &&
         left.hlsPort == right.hlsPort;
}

static void printUsage(const char* program) {
  std::fprintf(stderr,
    "Usage: %s [options]\n"
    "\n"
    "Options:\n"
    "  --rtsp                         start RTSP server immediately\n"
    "  --rtsp-port=<port>             RTSP port, default %u\n"
    "  --rtsp-path=<name>             RTSP path, default stream\n"
    "  --service-ref=<ref>            Enigma2 service reference for OpenATV 8001 backend\n"
    "  --encoder=<auto|0|1>           preferred OpenATV hardware encoder, default auto\n"
    "  --video-bitrate=<kbit|bit>     video bitrate, default 1500 kbit/s\n"
    "  --video-codec=<h264|h265>       video codec for OpenATV 8001 backend, default h264\n"
    "  --audio-bitrate=<kbit>         audio bitrate, default 96 kbit/s\n"
    "  --width=<pixels>               output width, default 720\n"
    "  --height=<pixels>              output height, default 576\n"
    "  --framerate=<fps|milli-fps>    output framerate, default 23.976\n"
    "  --aspect-ratio=<0|1|2>         encoder aspect ratio value, default 2\n"
    "  --interlaced=<0|1>             encoder interlaced value, default 0\n"
    "  --help                         show this help\n",
    program, DEFAULT_RTSP_PORT);
}

static bool readOptionValue(int& index, int argc, char** argv,
                            const char* name, const char** value, bool* matched) {
  *matched = false;
  *value = NULL;
  const char* arg = argv[index];
  size_t nameLength = std::strlen(name);

  if (!std::strcmp(arg, name)) {
    *matched = true;
    if (index + 1 >= argc) {
      std::fprintf(stderr, "%s needs a value\n", name);
      return false;
    }
    *value = argv[++index];
    return true;
  }

  if (!std::strncmp(arg, name, nameLength) && arg[nameLength] == '=') {
    *matched = true;
    *value = arg + nameLength + 1;
    return true;
  }

  return true;
}

static bool envEnabled(const char* name) {
  const char* value = std::getenv(name);
  return value && *value && std::strcmp(value, "0") && std::strcmp(value, "false") && std::strcmp(value, "no");
}

static std::string socketAddressName(const sockaddr_storage& addr) {
  char host[INET6_ADDRSTRLEN];
  std::memset(host, 0, sizeof(host));
  if (addr.ss_family == AF_INET) {
    const sockaddr_in* in = reinterpret_cast<const sockaddr_in*>(&addr);
    if (::inet_ntop(AF_INET, &in->sin_addr, host, sizeof(host))) return host;
  } else if (addr.ss_family == AF_INET6) {
    const sockaddr_in6* in6 = reinterpret_cast<const sockaddr_in6*>(&addr);
    if (IN6_IS_ADDR_V4MAPPED(&in6->sin6_addr)) {
      in_addr in4;
      std::memcpy(&in4, &in6->sin6_addr.s6_addr[12], sizeof(in4));
      if (::inet_ntop(AF_INET, &in4, host, sizeof(host))) return host;
    }
    if (::inet_ntop(AF_INET6, &in6->sin6_addr, host, sizeof(host))) return host;
  }
  return "";
}

static bool parseIntOption(const char* name, const char* value, int* output) {
  if (!value || !*value) {
    std::fprintf(stderr, "%s needs an integer value\n", name);
    return false;
  }
  char* end = NULL;
  long parsed = std::strtol(value, &end, 10);
  if (end && *end) {
    std::fprintf(stderr, "%s needs an integer value, got '%s'\n", name, value);
    return false;
  }
  *output = static_cast<int>(parsed);
  return true;
}

static bool parseUnsignedOption(const char* name, const char* value, unsigned* output) {
  int parsed = 0;
  if (!parseIntOption(name, value, &parsed)) return false;
  if (parsed <= 0 || parsed > 65535) {
    std::fprintf(stderr, "%s needs a TCP port value, got '%s'\n", name, value);
    return false;
  }
  *output = static_cast<unsigned>(parsed);
  return true;
}

static std::string hlsBaseName(const Settings& settings) {
  return sanitizeName(settings.hlsPath, "stream");
}

static std::string hlsPlaylistName(const Settings& settings) {
  return hlsBaseName(settings) + ".m3u8";
}

static std::string gstQuoted(const std::string& value) {
  std::string result = "\"";
  for (std::string::const_iterator it = value.begin(); it != value.end(); ++it) {
    if (*it == '"' || *it == '\\') result += '\\';
    result += *it;
  }
  result += "\"";
  return result;
}

struct GstFraction {
  int numerator;
  int denominator;
};

struct DreamVideoCaps {
  int width;
  int height;
  GstFraction framerate;
};

static int normalizedDimension(int value, int fallback) {
  return value > 0 ? value : fallback;
}

static int integerGcd(int a, int b) {
  if (a < 0) a = -a;
  if (b < 0) b = -b;
  while (b != 0) {
    int tmp = a % b;
    a = b;
    b = tmp;
  }
  return a > 0 ? a : 1;
}

static GstFraction normalizedFramerate(const Settings& settings) {
  GstFraction fraction;
  int framerate = settings.framerate > 0 ? settings.framerate : 25;
  if (framerate >= 1000) {
    fraction.numerator = framerate;
    fraction.denominator = 1000;
  } else {
    fraction.numerator = framerate;
    fraction.denominator = 1;
  }
  int divisor = integerGcd(fraction.numerator, fraction.denominator);
  fraction.numerator /= divisor;
  fraction.denominator /= divisor;
  return fraction;
}

static double fractionToDouble(const GstFraction& fraction) {
  return static_cast<double>(fraction.numerator) / static_cast<double>(fraction.denominator ? fraction.denominator : 1);
}

static bool sameFraction(const GstFraction& left, const GstFraction& right) {
  return left.numerator == right.numerator && left.denominator == right.denominator;
}

static GstFraction normalizedDreamFramerate(const Settings& settings) {
  GstFraction requested = normalizedFramerate(settings);
  if ((requested.numerator == 25 && requested.denominator == 1) ||
      (requested.numerator == 30 && requested.denominator == 1) ||
      (requested.numerator == 50 && requested.denominator == 1) ||
      (requested.numerator == 60 && requested.denominator == 1)) {
    return requested;
  }

  double fps = fractionToDouble(requested);
  GstFraction mapped;
  mapped.denominator = 1;
  if (fps <= 27.5) mapped.numerator = 25;
  else if (fps <= 40.0) mapped.numerator = 30;
  else if (fps <= 55.0) mapped.numerator = 50;
  else mapped.numerator = 60;
  return mapped;
}

static const char* h264ProfileName(const Settings& settings) {
  return settings.profile == 1 ? "high" : "main";
}

static bool isExactDreamResolution(int width, int height) {
  return (width == 720 && height == 576) ||
         (width == 1280 && height == 720) ||
         (width == 1920 && height == 1080);
}

static DreamVideoCaps normalizedDreamVideoCaps(const Settings& settings) {
  int width = normalizedDimension(settings.width, 720);
  int height = normalizedDimension(settings.height, 576);
  DreamVideoCaps caps;
  caps.framerate = normalizedDreamFramerate(settings);

  if (isExactDreamResolution(width, height)) {
    caps.width = width;
    caps.height = height;
    return caps;
  }

  bool requestedWidescreen = width > 0 && height > 0 && (width * 9 == height * 16);
  if (requestedWidescreen) {
    if (width > 1280 || height > 720) {
      caps.width = 1920;
      caps.height = 1080;
    } else {
      caps.width = 1280;
      caps.height = 720;
    }
    return caps;
  }

  if (width <= 720 && height <= 576) {
    caps.width = 720;
    caps.height = 576;
  } else if (width > 1280 || height > 720) {
    caps.width = 1920;
    caps.height = 1080;
  } else {
    caps.width = 1280;
    caps.height = 720;
  }
  return caps;
}

static std::string dreamVideoCapsFilter(const Settings& settings) {
  DreamVideoCaps videoCaps = normalizedDreamVideoCaps(settings);
  std::ostringstream caps;
  caps << "video/x-h264,width=" << videoCaps.width
       << ",height=" << videoCaps.height
       << ",framerate=" << videoCaps.framerate.numerator << "/" << videoCaps.framerate.denominator
       << ",profile=" << h264ProfileName(settings);
  return caps.str();
}

static std::string dreamH264LiveChain() {
  std::string chain = "h264parse config-interval=-1";
  if (gstElementAvailable("h264timestamper")) {
    chain += " ! h264timestamper";
  } else {
    daemonLog(LOG_WARNING, "GStreamer element h264timestamper missing; H264 live timestamps are not normalized");
  }
  chain += " ! video/x-h264,stream-format=byte-stream,alignment=au";
  return chain;
}

static bool haveDreamSourceBackend() {
  GstElementFactory* audioFactory = gst_element_factory_find("dreamaudiosource");
  GstElementFactory* videoFactory = gst_element_factory_find("dreamvideosource");
  bool available = audioFactory && videoFactory && pathExists(DREAM_VIDEO_ENCODER) && pathExists(DREAM_AUDIO_ENCODER);
  if (audioFactory) gst_object_unref(audioFactory);
  if (videoFactory) gst_object_unref(videoFactory);
  return available;
}

static std::string normalizedVideoCodecString(const char* value) {
  std::string codec = value ? value : "";
  std::transform(codec.begin(), codec.end(), codec.begin(), [](unsigned char c) { return std::tolower(c); });
  if (codec == "h265" || codec == "hevc") return "h265";
  return "h264";
}

static std::string normalizedVideoCodec(const Settings& settings) {
  return normalizedVideoCodecString(settings.videoCodec.c_str());
}

static std::string openAtvTranscodingUrl(const Settings& settings) {
  int bitrate = settings.videoBitrate > 0 ? settings.videoBitrate : 1500;
  if (bitrate < 10000) bitrate *= 1000;
  int framerate = settings.framerate > 0 ? settings.framerate : 25;
  if (framerate < 1000) framerate *= 1000;
  int width = settings.width > 0 ? settings.width : 1280;
  int height = settings.height > 0 ? settings.height : 720;

  std::ostringstream url;
  url << "http://127.0.0.1:8001/" << settings.serviceRef
      << "?bitrate=" << bitrate
      << "&encoder=" << (settings.encoderIndex >= 0 ? std::to_string(settings.encoderIndex) : "auto")
      << "&width=" << width
      << "&height=" << height
      << "&framerate=" << framerate
      << "&vcodec=" << normalizedVideoCodec(settings)
      << "&acodec=aac"
      << "&aspectratio=" << settings.aspectRatio
      << "&interlaced=" << settings.interlaced
      << "&live555=1";
  return url.str();
}

struct HlsSegment {
  unsigned sequence = 0;
  std::string name;
  double duration = 0.0;
  std::shared_ptr<const std::vector<unsigned char> > data;
};

struct HlsSegmentPayload {
  std::shared_ptr<const std::vector<unsigned char> > owner;
  const unsigned char* data = NULL;
  size_t size = 0;
  bool bootstrap = false;
};

class HlsSegmentBuffer {
public:
  void setBootstrapDefaults(const std::string& baseName, const std::string& videoCodec,
                            int width, int height) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_baseName = sanitizeName(baseName, "stream");
    m_bootstrapDefaultCodec = tsVideoCodecFromName(videoCodec);
    m_bootstrapDefaultWidth = width > 0 ? width : 1280;
    m_bootstrapDefaultHeight = height > 0 ? height : 720;
    m_bootstrapEnabled = hlsBootstrapEnabled();
  }

  void beginBootstrapSession(const std::string& parameters) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (!m_bootstrapEnabled) return;
    TsVideoCodec codec = m_bootstrapDefaultCodec;
    int width = m_bootstrapDefaultWidth;
    int height = m_bootstrapDefaultHeight;
    parseBootstrapParameters(parameters, codec, width, height);

    const EmbeddedBootstrapAsset* requestedAsset = selectBootstrapAsset(codec, width, height);
    const bool sameAsset = m_bootstrapSessionActive && requestedAsset != NULL &&
      requestedAsset == m_bootstrapAsset;

    // Client-only URI values such as webtv_session can change without restarting
    // the source. Keep the generation bound to the running live ring unless the
    // requested codec/resolution needs a different embedded asset.
    if (m_running && sameAsset) {
      ++m_bootstrapRestartsSuppressed;
      daemonLog(LOG_INFO,
        "Reusing active HLS bootstrap generation=%s asset=%s session=%llu liveSession=%llu",
        m_bootstrapGeneration.c_str(), m_bootstrapAsset->id,
        static_cast<unsigned long long>(m_bootstrapSession),
        static_cast<unsigned long long>(m_liveBootstrapSession));
      return;
    }

    beginBootstrapSessionLocked(codec, width, height, parameters);
  }

  void start(const std::string& baseName, unsigned targetDuration, size_t maxSegments,
             const std::string& expectedVideoCodec, int width, int height) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_baseName = sanitizeName(baseName, "stream");
    m_bootstrapDefaultCodec = tsVideoCodecFromName(expectedVideoCodec);
    m_bootstrapDefaultWidth = width > 0 ? width : 1280;
    m_bootstrapDefaultHeight = height > 0 ? height : 720;
    m_bootstrapEnabled = hlsBootstrapEnabled();
    const EmbeddedBootstrapAsset* requestedBootstrap = m_bootstrapEnabled
      ? selectBootstrapAsset(m_bootstrapDefaultCodec, m_bootstrapDefaultWidth, m_bootstrapDefaultHeight)
      : NULL;
    if (m_bootstrapEnabled && (!m_bootstrapSessionActive || requestedBootstrap != m_bootstrapAsset)) {
      beginBootstrapSessionLocked(m_bootstrapDefaultCodec, m_bootstrapDefaultWidth,
        m_bootstrapDefaultHeight, std::string());
    }
    m_liveBootstrapSession = m_bootstrapSession;
    timeval generationTime;
    gettimeofday(&generationTime, NULL);
    std::ostringstream generation;
    generation << static_cast<long long>(generationTime.tv_sec)
               << std::setw(6) << std::setfill('0') << static_cast<long>(generationTime.tv_usec);
    m_generation = generation.str();
    m_targetDuration = targetDuration ? targetDuration : DEFAULT_HLS_TARGET_DURATION_SECONDS;
    m_maxSegments = maxSegments ? maxSegments : HLS_MAX_BUFFERED_SEGMENTS;
    m_playlistSegments = std::min(hlsPlaylistSegments(), m_maxSegments);
    m_segments.clear();
    m_current.clear();
    m_pending.clear();
    m_pendingPtsUs = 0;
    m_currentStartUs = 0;
    m_currentLastUs = 0;
    std::vector<unsigned char>().swap(m_startCandidate);
    std::vector<unsigned char>().swap(m_startConfigPrefix);
    m_startCandidateActive = false;
    m_startCandidateUs = 0;
    m_startConfigPrefixUs = 0;
    m_startConfigPrefixMask = 0;
    m_haveVideoPesStart = false;
    m_videoPesStartOffset = 0;
    m_videoPesStartUs = 0;
    m_videoPesRandomSeen = false;
    m_videoPesRaiSeen = false;
    m_accessConfigActive = false;
    m_accessConfigMask = 0;
    m_accessConfigOffset = 0;
    m_accessConfigUs = 0;
    m_recycledBuffers = 0;
    m_playlistTargetDuration = hlsPlaylistTargetDurationSeconds(m_targetDuration);
    const long configuredDelay = hlsPlaylistDelaySegments();
    m_startupPrefillSegments = std::max(
      HLS_MIN_STARTUP_PREFILL_SEGMENTS,
      static_cast<size_t>(configuredDelay >= 0 ? configuredDelay + 1 : 1));
    m_preferredStartBehindSeconds =
      static_cast<double>(HLS_PREFERRED_START_TARGET_DURATIONS) *
      static_cast<double>(m_playlistTargetDuration);
    m_sequence = 0;
    m_liveSequenceOffset = 0;
    m_liveSequenceOffsetSet = false;
    m_bootstrapTransitionUsed = false;
    m_startupOversizedSegmentsDropped = 0;
    m_pmtPid = 0x1fff;
    m_videoPid = 0x1fff;
    m_expectedVideoCodec = tsVideoCodecFromName(expectedVideoCodec);
    m_videoCodec = TsVideoCodec::Unknown;
    m_videoScanner.reset(TsVideoCodec::Unknown);
    m_loggedCodecMismatch = false;
    m_loggedH265Access = false;
    m_raiAccessPoints = 0;
    m_nalAccessPoints = 0;
    m_h265AccessWithoutRai = 0;
    m_h265IrapWithConfig = 0;
    m_h265IrapMissingConfig = 0;
    m_h265ConfigPrefixCuts = 0;
    m_h265RaiOnlyPes = 0;
    m_pcrPid = 0x1fff;
    m_havePcrRaw = false;
    m_havePcrClock = false;
    m_havePcrSourceTime = false;
    m_lastPcrRaw27 = 0;
    m_lastPcrSourceUs = 0;
    m_pcrClockUs = 0;
    m_pcrCount = 0;
    m_pcrGapMaxUs = 0;
    m_pcrGapOver500ms = 0;
    m_pcrGapOver1000ms = 0;
    m_pcrResets = 0;
    m_pcrBackwards = 0;
    m_pcrSparseAccepted = 0;
    m_pcrSourceConfirmed = 0;
    m_pcrSourceRebases = 0;
    m_fallbackClockPackets = 0;
    m_loggedPcrClock = false;
    m_haveLastAccessUs = false;
    m_lastAccessUs = 0;
    m_currentAccessStartUs = 0;
    m_accessGapMaxUs = 0;
    m_targetCuts = 0;
    m_predictiveCuts = 0;
    m_h264SparsePredictiveCuts = 0;
    m_patPacket.clear();
    m_pmtPacket.clear();
    m_running = true;
    daemonLog(LOG_INFO, "Started HLS segment ring base='%s' target=%u playlistTarget=%u playlistSegments=%u maxSegments=%u playlistDelay=%ld playlistMode=publish-all startupPrefill=%u preferredStart=%.0fs extXStart=%d independentSegments=0 expectedCodec=%s boundary=video-pes+rai/hevc-irap hevcConfigPrefix=1 clock=mpegts-pcr/source-validated cut=target+predict-next-access predictive=h265|h264-sparse-pcr minPredictive=%u%% bootstrap=%s bootstrapAsset=%s bootstrapTimeline=continuous-pcr-pts-dts bootstrapText='ENIGMA2 LIVE TV' bootstrapInitial=%u zeroCopy=1 recycle=1 hotPathInfoLogs=0",
      m_baseName.c_str(), m_targetDuration, m_playlistTargetDuration, static_cast<unsigned>(m_playlistSegments),
      static_cast<unsigned>(m_maxSegments), configuredDelay,
      static_cast<unsigned>(m_startupPrefillSegments), m_preferredStartBehindSeconds, hlsExtXStartEnabled() ? 1 : 0,
      tsVideoCodecName(m_expectedVideoCodec), HLS_PREDICTIVE_CUT_MIN_PERCENT,
      m_bootstrapEnabled ? "embedded-ts" : "off",
      m_bootstrapAsset ? m_bootstrapAsset->id : "none", HLS_BOOTSTRAP_INITIAL_SEGMENTS);
  }

  void stop() {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (!m_running && m_segments.empty() && m_current.empty()) return;
    if (m_videoCodec == TsVideoCodec::H265 && m_videoPesRaiSeen &&
        !m_videoScanner.pesRandomAccess()) {
      ++m_h265RaiOnlyPes;
    }
    m_running = false;
    m_segments.clear();
    m_current.clear();
    m_pending.clear();
    m_pendingPtsUs = 0;
    std::vector<unsigned char>().swap(m_startCandidate);
    std::vector<unsigned char>().swap(m_startConfigPrefix);
    m_startCandidateActive = false;
    m_startConfigPrefixMask = 0;
    m_haveVideoPesStart = false;
    m_videoPesRaiSeen = false;
    m_accessConfigActive = false;
    m_accessConfigMask = 0;
    m_patPacket.clear();
    m_pmtPacket.clear();
    daemonLog(LOG_INFO,
      "Stopped HLS segment ring recycledBuffers=%llu codec=%s expectedCodec=%s raiAccess=%llu nalAccess=%llu h265NoRai=%llu h265IrapConfig=%llu h265IrapMissingConfig=%llu h265ConfigPrefixCuts=%llu h265RaiOnlyPes=%llu nalMalformedPes=%llu clock=%s pcrPid=0x%04x pcrCount=%llu pcrGapMax=%.3fms over500ms=%llu over1000ms=%llu pcrResets=%llu pcrBackwards=%llu pcrSparseAccepted=%llu pcrSourceConfirmed=%llu pcrSourceRebases=%llu fallbackPackets=%llu accessGapMax=%.3fms targetCuts=%llu predictiveCuts=%llu h264SparsePredictiveCuts=%llu bootstrapAsset=%s bootstrapPublished=%llu bootstrapPlaylists=%llu bootstrapSegments=%llu bootstrapRebasedSegments=%llu bootstrapTransition=%d liveOffset=%llu bootstrapRestartsSuppressed=%llu startupOversizedDropped=%llu",
      static_cast<unsigned long long>(m_recycledBuffers),
      tsVideoCodecName(m_videoCodec),
      tsVideoCodecName(m_expectedVideoCodec),
      static_cast<unsigned long long>(m_raiAccessPoints),
      static_cast<unsigned long long>(m_nalAccessPoints),
      static_cast<unsigned long long>(m_h265AccessWithoutRai),
      static_cast<unsigned long long>(m_h265IrapWithConfig),
      static_cast<unsigned long long>(m_h265IrapMissingConfig),
      static_cast<unsigned long long>(m_h265ConfigPrefixCuts),
      static_cast<unsigned long long>(m_h265RaiOnlyPes),
      static_cast<unsigned long long>(m_videoScanner.malformedPes()),
      m_havePcrClock ? "pcr" : "fallback",
      m_pcrPid,
      static_cast<unsigned long long>(m_pcrCount),
      static_cast<double>(m_pcrGapMaxUs) / 1000.0,
      static_cast<unsigned long long>(m_pcrGapOver500ms),
      static_cast<unsigned long long>(m_pcrGapOver1000ms),
      static_cast<unsigned long long>(m_pcrResets),
      static_cast<unsigned long long>(m_pcrBackwards),
      static_cast<unsigned long long>(m_pcrSparseAccepted),
      static_cast<unsigned long long>(m_pcrSourceConfirmed),
      static_cast<unsigned long long>(m_pcrSourceRebases),
      static_cast<unsigned long long>(m_fallbackClockPackets),
      static_cast<double>(m_accessGapMaxUs) / 1000.0,
      static_cast<unsigned long long>(m_targetCuts),
      static_cast<unsigned long long>(m_predictiveCuts),
      static_cast<unsigned long long>(m_h264SparsePredictiveCuts),
      m_bootstrapAsset ? m_bootstrapAsset->id : "none",
      static_cast<unsigned long long>(m_bootstrapHighestPublished),
      static_cast<unsigned long long>(m_bootstrapPlaylistResponses),
      static_cast<unsigned long long>(m_bootstrapSegmentResponses),
      static_cast<unsigned long long>(m_bootstrapRebasedSegmentResponses),
      m_bootstrapTransitionUsed ? 1 : 0,
      static_cast<unsigned long long>(m_liveSequenceOffset),
      static_cast<unsigned long long>(m_bootstrapRestartsSuppressed),
      static_cast<unsigned long long>(m_startupOversizedSegmentsDropped));
  }

  void push(const unsigned char* data, size_t size, const timeval& pts) {
    if (!data || !size) return;
    std::lock_guard<std::mutex> lock(m_mutex);
    if (!m_running) return;

    const int64_t ptsUs = static_cast<int64_t>(pts.tv_sec) * 1000000LL + pts.tv_usec;
    size_t offset = 0;

    // Complete a TS packet that was split across two appsink buffers.
    if (!m_pending.empty()) {
      const size_t needed = TS_PACKET_SIZE - m_pending.size();
      const size_t take = std::min(needed, size);
      m_pending.insert(m_pending.end(), data, data + take);
      offset += take;
      if (m_pending.size() < TS_PACKET_SIZE) return;
      if (m_pending[0] == 0x47) {
        processPacketLocked(&m_pending[0], m_pendingPtsUs);
      }
      m_pending.clear();
    }

    if (offset >= size) return;
    size_t sync = syncOffset(data + offset, size - offset);
    if (sync == static_cast<size_t>(-1)) return;
    offset += sync;

    while (offset + TS_PACKET_SIZE <= size) {
      const unsigned char* packet = data + offset;
      if (packet[0] != 0x47) {
        size_t next = syncOffset(data + offset + 1, size - offset - 1);
        if (next == static_cast<size_t>(-1)) return;
        offset += 1 + next;
        continue;
      }
      processPacketLocked(packet, ptsUs);
      offset += TS_PACKET_SIZE;
    }

    // Keep the incomplete tail for the next appsink sample instead of dropping it.
    if (offset < size && data[offset] == 0x47) {
      m_pending.assign(data + offset, data + size);
      m_pendingPtsUs = ptsUs;
    }
  }

  std::string playlist(const std::string& requestName) {
    (void)requestName;
    std::lock_guard<std::mutex> lock(m_mutex);
    const bool liveReady = m_segments.size() >= m_startupPrefillSegments &&
      (!m_bootstrapSessionActive || m_liveBootstrapSession == m_bootstrapSession);

    if (!liveReady && m_bootstrapEnabled && m_bootstrapSessionActive && m_bootstrapAsset) {
      return bootstrapPlaylistLocked();
    }

    // Once the startup prefill is complete, publish every completed segment.
    // EXT-X-START asks new clients to begin safely behind the live edge without
    // withholding media that can already be downloaded into their buffer.
    size_t endIndex = liveReady ? m_segments.size() : 0;
    size_t visibleCount = endIndex;
    if (visibleCount > m_playlistSegments) visibleCount = m_playlistSegments;
    size_t startIndex = visibleCount ? endIndex - visibleCount : endIndex;

    if (liveReady && !m_liveSequenceOffsetSet) {
      m_liveSequenceOffset = m_bootstrapHighestPublished;
      m_liveSequenceOffsetSet = true;
      m_bootstrapTransitionUsed = m_liveSequenceOffset > 0;
      if (m_bootstrapTransitionUsed) {
        daemonLog(LOG_INFO,
          "HLS bootstrap switched to live after virtualSequence=%llu liveSegments=%u discontinuity=1",
          static_cast<unsigned long long>(m_liveSequenceOffset),
          static_cast<unsigned>(m_segments.size()));
      }
    }

    uint64_t mediaSequence = m_liveSequenceOffset + static_cast<uint64_t>(m_sequence) + 1ULL;
    if (visibleCount) {
      mediaSequence = m_liveSequenceOffset + static_cast<uint64_t>(m_segments[startIndex].sequence);
    } else if (!m_segments.empty()) {
      mediaSequence = m_liveSequenceOffset + static_cast<uint64_t>(m_segments.front().sequence);
    }
    const unsigned targetDuration = m_playlistTargetDuration ? m_playlistTargetDuration : m_targetDuration;

    std::ostringstream out;
    out << "#EXTM3U\n"
        << "#EXT-X-VERSION:3\n"
        << "#EXT-X-TARGETDURATION:" << targetDuration << "\n"
        << "#EXT-X-MEDIA-SEQUENCE:" << mediaSequence << "\n";

    if (m_bootstrapTransitionUsed) {
      out << "#EXT-X-DISCONTINUITY-SEQUENCE:"
          << (startIndex > 0 ? 1 : 0) << "\n";
    }
    out << std::fixed << std::setprecision(3);

    if (visibleCount && hlsExtXStartEnabled()) {
      double visibleDuration = 0.0;
      for (size_t i = startIndex; i < endIndex; ++i) {
        visibleDuration += m_segments[i].duration;
      }
      const double startBehind = std::min(m_preferredStartBehindSeconds, visibleDuration);
      if (startBehind > 0.0) {
        out << "#EXT-X-START:TIME-OFFSET=-" << startBehind << ",PRECISE=NO\n";
      }
    }

    for (size_t i = startIndex; i < endIndex; ++i) {
      if (m_bootstrapTransitionUsed && startIndex == 0 && i == 0) {
        out << "#EXT-X-DISCONTINUITY\n";
      }
      out << "#EXTINF:" << m_segments[i].duration << ",\n"
          << "/" << m_segments[i].name << "\n";
    }
    return out.str();
  }

  bool getSegment(const std::string& name, HlsSegmentPayload& payload) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    payload = HlsSegmentPayload();
    for (std::deque<HlsSegment>::const_iterator it = m_segments.begin(); it != m_segments.end(); ++it) {
      if (it->name == name) {
        payload.owner = it->data;
        if (!payload.owner) return false;
        payload.data = payload.owner->empty() ? NULL : &(*payload.owner)[0];
        payload.size = payload.owner->size();
        return true;
      }
    }

    uint64_t virtualSequence = 0;
    if (!parseBootstrapSegmentNameLocked(name, virtualSequence) || !m_bootstrapAsset ||
        virtualSequence == 0 || virtualSequence > m_bootstrapHighestPublished) {
      return false;
    }
    const size_t index = static_cast<size_t>((virtualSequence - 1ULL) % m_bootstrapAsset->segmentCount);
    const uint64_t cycle = (virtualSequence - 1ULL) /
      static_cast<uint64_t>(m_bootstrapAsset->segmentCount);
    const uint32_t offset = m_bootstrapAsset->offsets[index];
    const uint32_t size = m_bootstrapAsset->sizes[index];
    if (static_cast<size_t>(offset) + size > m_bootstrapAsset->dataSize) return false;
    if (cycle == 0) {
      payload.data = m_bootstrapAsset->data + offset;
      payload.size = size;
    } else {
      std::shared_ptr<std::vector<unsigned char> > rebased(
        new std::vector<unsigned char>(
          m_bootstrapAsset->data + offset,
          m_bootstrapAsset->data + offset + size));
      const uint64_t ticksPerSegment =
        static_cast<uint64_t>(HLS_BOOTSTRAP_PUBLISH_INTERVAL_US) *
        90000ULL / 1000000ULL;
      const uint64_t ticksPerCycle =
        ticksPerSegment * static_cast<uint64_t>(m_bootstrapAsset->segmentCount);
      const uint64_t offset90k =
        ((cycle % MPEG_TS_TIMESTAMP_MODULUS) * ticksPerCycle) %
        MPEG_TS_TIMESTAMP_MODULUS;
      rebaseBootstrapSegment(*rebased, offset90k);
      payload.owner = rebased;
      payload.data = rebased->empty() ? NULL : &(*rebased)[0];
      payload.size = rebased->size();
      ++m_bootstrapRebasedSegmentResponses;
    }
    payload.bootstrap = true;
    ++m_bootstrapSegmentResponses;
    return true;
  }

private:
  static std::string bootstrapQueryValue(const std::string& parameters, const char* key) {
    const std::string prefix = std::string(key) + "=";
    size_t begin = 0;
    while (begin <= parameters.size()) {
      size_t end = parameters.find('&', begin);
      if (end == std::string::npos) end = parameters.size();
      const std::string item = parameters.substr(begin, end - begin);
      if (item.compare(0, prefix.size(), prefix) == 0) {
        return item.substr(prefix.size());
      }
      if (end == parameters.size()) break;
      begin = end + 1;
    }
    return "";
  }

  static bool bootstrapQueryInt(const std::string& parameters, const char* key, int& value) {
    const std::string text = bootstrapQueryValue(parameters, key);
    if (text.empty()) return false;
    char* end = NULL;
    errno = 0;
    long parsed = std::strtol(text.c_str(), &end, 10);
    if (errno || end == text.c_str() || *end || parsed <= 0 || parsed > 8192) return false;
    value = static_cast<int>(parsed);
    return true;
  }

  static void parseBootstrapParameters(const std::string& parameters, TsVideoCodec& codec,
                                       int& width, int& height) {
    const std::string codecText = bootstrapQueryValue(parameters, "vcodec");
    if (!codecText.empty()) codec = tsVideoCodecFromName(normalizedVideoCodecString(codecText.c_str()));
    bootstrapQueryInt(parameters, "width", width);
    bootstrapQueryInt(parameters, "height", height);
  }

  void beginBootstrapSessionLocked(TsVideoCodec codec, int width, int height,
                                   const std::string& parameters) {
    const EmbeddedBootstrapAsset* asset = selectBootstrapAsset(codec, width, height);
    if (!asset) {
      m_bootstrapSessionActive = false;
      m_bootstrapAsset = NULL;
      daemonLog(LOG_WARNING, "No embedded HLS bootstrap asset for codec=%s", tsVideoCodecName(codec));
      return;
    }

    timeval generationTime;
    gettimeofday(&generationTime, NULL);
    std::ostringstream generation;
    generation << static_cast<long long>(generationTime.tv_sec)
               << std::setw(6) << std::setfill('0') << static_cast<long>(generationTime.tv_usec);
    m_bootstrapGeneration = generation.str();
    m_bootstrapAsset = asset;
    m_bootstrapNamePrefix = m_baseName + "-bootstrap-" + asset->id + "-" + m_bootstrapGeneration + "-";
    m_bootstrapStartMonoUs = monotonicNowUs();
    m_bootstrapHighestPublished = 0;
    m_liveSequenceOffset = 0;
    m_liveSequenceOffsetSet = false;
    m_bootstrapTransitionUsed = false;
    m_bootstrapSessionActive = true;
    ++m_bootstrapSession;
    m_bootstrapPlaylistResponses = 0;
    m_bootstrapSegmentResponses = 0;
    m_bootstrapRebasedSegmentResponses = 0;
    m_bootstrapRestartsSuppressed = 0;
    daemonLog(LOG_INFO,
      "Started embedded HLS bootstrap generation=%s text='ENIGMA2 LIVE TV' requested=%s/%dx%d asset=%s segments=%u loopDuration=%.3fs initial=%u",
      m_bootstrapGeneration.c_str(), tsVideoCodecName(codec), width, height, asset->id,
      static_cast<unsigned>(asset->segmentCount),
      embeddedBootstrapCycleDurationLocked(), HLS_BOOTSTRAP_INITIAL_SEGMENTS);
  }

  double embeddedBootstrapCycleDurationLocked() const {
    if (!m_bootstrapAsset) return 0.0;
    uint64_t durationUs = 0;
    for (size_t i = 0; i < m_bootstrapAsset->segmentCount; ++i) {
      durationUs += m_bootstrapAsset->durationsUs[i];
    }
    return static_cast<double>(durationUs) / 1000000.0;
  }

  uint64_t bootstrapPublishedCountLocked() const {
    if (!m_bootstrapSessionActive || !m_bootstrapAsset) return 0;
    int64_t elapsedUs = monotonicNowUs() - m_bootstrapStartMonoUs;
    if (elapsedUs < 0) elapsedUs = 0;
    return static_cast<uint64_t>(HLS_BOOTSTRAP_INITIAL_SEGMENTS) +
      static_cast<uint64_t>(elapsedUs / HLS_BOOTSTRAP_PUBLISH_INTERVAL_US);
  }

  std::string bootstrapSegmentNameLocked(uint64_t virtualSequence) const {
    std::ostringstream name;
    name << m_bootstrapNamePrefix << std::setw(6) << std::setfill('0')
         << virtualSequence << ".ts";
    return name.str();
  }

  bool parseBootstrapSegmentNameLocked(const std::string& name, uint64_t& virtualSequence) const {
    virtualSequence = 0;
    if (!m_bootstrapSessionActive || m_bootstrapNamePrefix.empty() ||
        name.compare(0, m_bootstrapNamePrefix.size(), m_bootstrapNamePrefix) != 0 ||
        name.size() <= m_bootstrapNamePrefix.size() + 3 ||
        name.compare(name.size() - 3, 3, ".ts") != 0) {
      return false;
    }
    const std::string number = name.substr(
      m_bootstrapNamePrefix.size(), name.size() - m_bootstrapNamePrefix.size() - 3);
    if (number.empty()) return false;
    char* end = NULL;
    errno = 0;
    unsigned long long parsed = std::strtoull(number.c_str(), &end, 10);
    if (errno || end == number.c_str() || *end || parsed == 0) return false;
    virtualSequence = static_cast<uint64_t>(parsed);
    return true;
  }

  std::string bootstrapPlaylistLocked() {
    const uint64_t published = bootstrapPublishedCountLocked();
    if (published > m_bootstrapHighestPublished) m_bootstrapHighestPublished = published;
    ++m_bootstrapPlaylistResponses;

    const uint64_t visibleCount = std::min<uint64_t>(
      published, static_cast<uint64_t>(m_playlistSegments));
    const uint64_t startSequence = published >= visibleCount
      ? published - visibleCount + 1ULL : 1ULL;
    const unsigned targetDuration = m_playlistTargetDuration
      ? m_playlistTargetDuration : DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS;

    std::ostringstream out;
    out << "#EXTM3U\n"
        << "#EXT-X-VERSION:3\n"
        << "#EXT-X-TARGETDURATION:" << targetDuration << "\n"
        << "#EXT-X-MEDIA-SEQUENCE:" << startSequence << "\n";
    out << std::fixed << std::setprecision(3);
    for (uint64_t sequence = startSequence; sequence <= published; ++sequence) {
      const size_t index = static_cast<size_t>(
        (sequence - 1ULL) % static_cast<uint64_t>(m_bootstrapAsset->segmentCount));
      out << "#EXTINF:"
          << static_cast<double>(m_bootstrapAsset->durationsUs[index]) / 1000000.0
          << ",\n/" << bootstrapSegmentNameLocked(sequence) << "\n";
    }
    return out.str();
  }

  void processPacketLocked(const unsigned char* packet, int64_t fallbackPtsUs) {
    updatePsiCache(packet);
    const int64_t mediaUs = updateMediaClockLocked(packet, fallbackPtsUs);

    const uint16_t pid = tsPacketPid(packet);
    const bool isVideoPacket = m_videoPid != 0x1fff && pid == m_videoPid;
    const bool videoPesStart = isVideoPacket && tsPacketPayloadUnitStart(packet);

    if (videoPesStart) {
      // The scanner still describes the PES that ended immediately before this
      // one.  Use it to retain only consecutive HEVC parameter-set PES packets;
      // a VCL picture breaks the prefix chain, so no P/B picture can be moved in
      // front of a later IRAP.
      if (m_videoCodec == TsVideoCodec::H265) {
        if (m_videoPesRaiSeen && !m_videoScanner.pesRandomAccess()) {
          ++m_h265RaiOnlyPes;
        }

        if (m_current.empty() && m_startCandidateActive) {
          const uint8_t previousConfig = m_videoScanner.pesConfigMask();
          if (!m_videoScanner.pesHasVcl() && previousConfig != 0) {
            if (m_startConfigPrefix.empty()) {
              m_startConfigPrefixUs = m_startCandidateUs;
              m_startConfigPrefixMask = 0;
            }
            if (m_startConfigPrefix.size() + m_startCandidate.size() <=
                HLS_START_CANDIDATE_MAX_BYTES) {
              m_startConfigPrefix.insert(m_startConfigPrefix.end(),
                m_startCandidate.begin(), m_startCandidate.end());
              m_startConfigPrefixMask |= previousConfig;
            } else {
              std::vector<unsigned char>().swap(m_startConfigPrefix);
              m_startConfigPrefixMask = 0;
              daemonLog(LOG_WARNING,
                "Discarded oversized HLS HEVC startup configuration prefix");
            }
          } else if (m_videoScanner.pesHasVcl()) {
            // Keep the prefix adjacent to the IRAP.  Reusing a parameter-set PES
            // across intervening pictures would place undecodable pictures at
            // the front of a new HLS segment.
            std::vector<unsigned char>().swap(m_startConfigPrefix);
            m_startConfigPrefixMask = 0;
          }
        } else if (!m_current.empty()) {
          if (m_videoScanner.pesHasVcl()) {
            m_accessConfigActive = false;
            m_accessConfigMask = 0;
          } else if (m_videoScanner.pesConfigMask() != 0) {
            if (!m_accessConfigActive) {
              m_accessConfigActive = true;
              m_accessConfigOffset = m_videoPesStartOffset;
              m_accessConfigUs = m_videoPesStartUs;
              m_accessConfigMask = 0;
            }
            m_accessConfigMask |= m_videoScanner.pesConfigMask();
          }
        }
      }

      m_videoScanner.beginPes();
      m_videoPesRaiSeen = false;

      if (m_current.empty()) {
        // H.264 keeps v9's exact latest-PES startup behavior.  HEVC keeps a
        // separate, bounded chain of configuration-only PES packets and starts
        // a fresh candidate for this PES.
        m_startCandidate.clear();
        m_startCandidateActive = true;
        m_startCandidateUs = mediaUs;
        if (m_videoCodec != TsVideoCodec::H265) {
          std::vector<unsigned char>().swap(m_startConfigPrefix);
          m_startConfigPrefixMask = 0;
        }
      } else {
        m_haveVideoPesStart = true;
        m_videoPesStartOffset = m_current.size();
        m_videoPesStartUs = mediaUs;
        m_videoPesRandomSeen = false;
      }
    }

    const bool randomAccessIndicator =
      isVideoPacket && tsPacketHasRandomAccessIndicator(packet);
    if (randomAccessIndicator && !m_videoPesRaiSeen) {
      m_videoPesRaiSeen = true;
      ++m_raiAccessPoints;
    }

    VideoPesScanUpdate scan;
    if (isVideoPacket) scan = m_videoScanner.feedTsPacket(packet);
    if (scan.newRandomAccess) {
      ++m_nalAccessPoints;
      if (m_videoCodec == TsVideoCodec::H265) {
        if (!m_videoPesRaiSeen) ++m_h265AccessWithoutRai;
        uint8_t configMask = m_videoScanner.pesConfigMask();
        if (m_current.empty()) configMask |= m_startConfigPrefixMask;
        else if (m_accessConfigActive) configMask |= m_accessConfigMask;
        if (tsVideoConfigComplete(m_videoCodec, configMask)) {
          ++m_h265IrapWithConfig;
        } else {
          ++m_h265IrapMissingConfig;
        }
        if (!m_loggedH265Access) {
          m_loggedH265Access = true;
          daemonLog(LOG_INFO,
            "HLS HEVC access detection active irapType=%u rai=%d configMask=0x%02x required=0x%02x",
            static_cast<unsigned>(scan.randomAccessNalType),
            m_videoPesRaiSeen ? 1 : 0,
            static_cast<unsigned>(configMask),
            static_cast<unsigned>(tsVideoRequiredConfigMask(m_videoCodec)));
        }
      }
    }

    const bool randomAccess = randomAccessIndicator ||
      (m_videoCodec == TsVideoCodec::H265 && scan.newRandomAccess);

    if (m_current.empty()) {
      // At startup retain the current video PES plus interleaved TS packets. For
      // HEVC, prepend only adjacent configuration-only PES data. This is a
      // one-time bounded buffer and never copies complete steady-state segments.
      if (!m_startCandidateActive) return;
      if (m_startCandidate.size() + TS_PACKET_SIZE > HLS_START_CANDIDATE_MAX_BYTES) {
        std::vector<unsigned char>().swap(m_startCandidate);
        std::vector<unsigned char>().swap(m_startConfigPrefix);
        m_startCandidateActive = false;
        m_startConfigPrefixMask = 0;
        daemonLog(LOG_WARNING, "Discarded oversized HLS startup PES candidate");
        return;
      }
      m_startCandidate.insert(m_startCandidate.end(), packet, packet + TS_PACKET_SIZE);
      if (!randomAccess) return;

      const uint8_t combinedConfig = static_cast<uint8_t>(
        m_startConfigPrefixMask | m_videoScanner.pesConfigMask());
      const bool useHevcConfigPrefix = m_videoCodec == TsVideoCodec::H265 &&
        !m_startConfigPrefix.empty() &&
        tsVideoConfigComplete(m_videoCodec, combinedConfig);
      const int64_t startUs = useHevcConfigPrefix
        ? m_startConfigPrefixUs : m_startCandidateUs;

      startCurrentLocked(startUs);
      const size_t psiPrefixSize = m_current.size();
      if (useHevcConfigPrefix) {
        m_current.insert(m_current.end(),
          m_startConfigPrefix.begin(), m_startConfigPrefix.end());
      }
      const size_t accessPesOffset = m_current.size();
      m_current.insert(m_current.end(), m_startCandidate.begin(), m_startCandidate.end());
      m_currentLastUs = mediaUs;
      std::vector<unsigned char>().swap(m_startCandidate);
      std::vector<unsigned char>().swap(m_startConfigPrefix);
      m_startCandidateActive = false;
      m_startConfigPrefixMask = 0;
      m_haveVideoPesStart = true;
      m_videoPesStartOffset = accessPesOffset;
      m_videoPesStartUs = m_startCandidateUs;
      m_videoPesRandomSeen = true;
      initializeAccessClockLocked(m_videoPesStartUs);
      m_accessConfigActive = false;
      m_accessConfigMask = 0;
      if (useHevcConfigPrefix && accessPesOffset > psiPrefixSize) {
        ++m_h265ConfigPrefixCuts;
      }
      return;
    }

    if (m_videoCodec == TsVideoCodec::H265 && scan.newConfigMask != 0 &&
        m_haveVideoPesStart) {
      if (!m_accessConfigActive) {
        m_accessConfigActive = true;
        m_accessConfigOffset = m_videoPesStartOffset;
        m_accessConfigUs = m_videoPesStartUs;
        m_accessConfigMask = 0;
      }
      m_accessConfigMask |= scan.newConfigMask;
    }

    m_current.insert(m_current.end(), packet, packet + TS_PACKET_SIZE);
    m_currentLastUs = mediaUs;

    if (!randomAccess || !m_haveVideoPesStart || m_videoPesRandomSeen) return;
    m_videoPesRandomSeen = true;
    bool predictiveCut = false;
    bool h264SparsePredictiveCut = false;
    if (!shouldCutAtAccessLocked(
          m_videoPesStartUs, predictiveCut, h264SparsePredictiveCut)) return;

    const bool useHevcConfigPrefix = m_videoCodec == TsVideoCodec::H265 &&
      m_accessConfigActive && tsVideoConfigComplete(m_videoCodec, m_accessConfigMask) &&
      m_accessConfigOffset <= m_videoPesStartOffset;
    const size_t boundaryOffset = useHevcConfigPrefix
      ? m_accessConfigOffset : m_videoPesStartOffset;
    const int64_t boundaryUs = useHevcConfigPrefix
      ? m_accessConfigUs : m_videoPesStartUs;
    if (boundaryOffset > m_current.size()) return;

    // RAI is normally on the first TS packet of the access PES. If a driver
    // puts it later, move only that PES prefix. For HEVC, an adjacent chain of
    // VPS/SPS/PPS-only PES packets can be moved as well.
    const size_t accessOffsetWithinPrefix = m_videoPesStartOffset >= boundaryOffset
      ? m_videoPesStartOffset - boundaryOffset : 0;
    std::vector<unsigned char> nextPesPrefix(
      m_current.begin() + boundaryOffset, m_current.end());
    m_current.resize(boundaryOffset);
    finalizeCurrentLocked(boundaryUs,
      h264SparsePredictiveCut ? "predictive-h264-sparse-pcr" :
      predictiveCut ? "predictive-access" : "target");
    startCurrentLocked(boundaryUs);
    m_currentAccessStartUs = m_videoPesStartUs;
    const size_t psiPrefixSize = m_current.size();
    m_current.insert(m_current.end(), nextPesPrefix.begin(), nextPesPrefix.end());
    m_videoPesStartOffset = psiPrefixSize + accessOffsetWithinPrefix;
    m_currentLastUs = mediaUs;
    m_haveVideoPesStart = true;
    m_videoPesRandomSeen = true;
    if (useHevcConfigPrefix && accessOffsetWithinPrefix > 0) {
      ++m_h265ConfigPrefixCuts;
    }
    m_accessConfigActive = false;
    m_accessConfigMask = 0;
  }

  static size_t syncOffset(const unsigned char* data, size_t size) {
    for (size_t sync = 0; sync < TS_PACKET_SIZE && sync < size; ++sync) {
      if (data[sync] != 0x47) continue;
      bool aligned = true;
      for (size_t probe = sync; probe < size && probe < sync + TS_PACKET_SIZE * 3; probe += TS_PACKET_SIZE) {
        if (data[probe] != 0x47) {
          aligned = false;
          break;
        }
      }
      if (aligned) return sync;
    }
    return static_cast<size_t>(-1);
  }

  int64_t segmentDurationUs(int64_t ptsUs) const {
    if (!m_currentStartUs) return 0;
    return ptsUs >= m_currentStartUs ? ptsUs - m_currentStartUs : 0;
  }

  void initializeAccessClockLocked(int64_t accessUs) {
    m_haveLastAccessUs = true;
    m_lastAccessUs = accessUs;
    m_currentAccessStartUs = accessUs;
  }

  bool shouldCutAtAccessLocked(int64_t accessUs, bool& predictiveCut,
                                   bool& h264SparsePredictiveCut) {
    predictiveCut = false;
    h264SparsePredictiveCut = false;
    if (!m_haveLastAccessUs) {
      initializeAccessClockLocked(accessUs);
      return false;
    }
    if (accessUs <= m_lastAccessUs) {
      m_lastAccessUs = accessUs;
      return false;
    }

    const int64_t accessGapUs = accessUs - m_lastAccessUs;
    m_lastAccessUs = accessUs;
    if (accessGapUs > m_accessGapMaxUs) m_accessGapMaxUs = accessGapUs;
    if (accessUs <= m_currentAccessStartUs) return false;

    const int64_t elapsedUs = accessUs - m_currentAccessStartUs;
    const int64_t targetUs = static_cast<int64_t>(m_targetDuration) * 1000000LL;
    if (elapsedUs >= targetUs) {
      ++m_targetCuts;
      return true;
    }

    const int64_t predictiveMinimumUs =
      targetUs * static_cast<int64_t>(HLS_PREDICTIVE_CUT_MIN_PERCENT) / 100LL;
    // Use the just-observed GOP as the estimate for the next one. HEVC uses
    // this unconditionally because its IRAP cadence can sit just below the
    // target. AVC uses it only when this same access interval is coarse enough
    // to be an accepted sparse-PCR interval. This fixes HiSilicon AVC without
    // changing normal AVC streams that carry PCR every few tens of milliseconds.
    const bool h265Predictive = m_videoCodec == TsVideoCodec::H265;
    const bool h264SparsePredictive =
      m_videoCodec == TsVideoCodec::H264 && m_pcrSparseAccepted > 0 &&
      accessGapUs > HLS_PCR_FAST_CADENCE_MAX_US;
    if ((h265Predictive || h264SparsePredictive) &&
        elapsedUs >= predictiveMinimumUs && accessGapUs > 0 &&
        accessGapUs <= targetUs * 2 && elapsedUs + accessGapUs > targetUs) {
      predictiveCut = true;
      if (h264SparsePredictive) {
        h264SparsePredictiveCut = true;
        ++m_h264SparsePredictiveCuts;
      }
      ++m_predictiveCuts;
      return true;
    }
    return false;
  }

  int64_t pcrUnconfirmedGapLimitUs() const {
    int64_t limitUs = static_cast<int64_t>(m_targetDuration) * 1000000LL +
      static_cast<int64_t>(HLS_PLAYLIST_TARGET_HEADROOM_SECONDS) * 1000000LL;
    if (limitUs < HLS_PCR_FAST_CADENCE_MAX_US) {
      limitUs = HLS_PCR_FAST_CADENCE_MAX_US;
    }
    if (limitUs > HLS_PCR_ABSOLUTE_MAX_FORWARD_US) {
      limitUs = HLS_PCR_ABSOLUTE_MAX_FORWARD_US;
    }
    return limitUs;
  }

  int64_t rebasePcrClockFromSourceLocked(int64_t sourceDeltaUs) {
    if (sourceDeltaUs > 0 && sourceDeltaUs <= pcrUnconfirmedGapLimitUs()) {
      m_pcrClockUs += sourceDeltaUs;
      ++m_pcrSourceRebases;
    }
    return m_pcrClockUs;
  }

  int64_t updateMediaClockLocked(const unsigned char* packet, int64_t fallbackPtsUs) {
    uint64_t pcrRaw27 = 0;
    const uint16_t pid = tsPacketPid(packet);
    if (!tsPacketPcr27(packet, pcrRaw27) ||
        (m_pcrPid != 0x1fff && pid != m_pcrPid)) {
      if (!m_havePcrClock) ++m_fallbackClockPackets;
      return m_havePcrClock ? m_pcrClockUs : fallbackPtsUs;
    }

    if (m_pcrPid == 0x1fff) m_pcrPid = pid;
    ++m_pcrCount;

    int64_t sourceDeltaUs = 0;
    if (m_havePcrSourceTime && fallbackPtsUs >= m_lastPcrSourceUs) {
      sourceDeltaUs = fallbackPtsUs - m_lastPcrSourceUs;
    }
    m_havePcrSourceTime = true;
    m_lastPcrSourceUs = fallbackPtsUs;

    if (!m_havePcrRaw) {
      m_havePcrRaw = true;
      m_lastPcrRaw27 = pcrRaw27;
      if (!m_havePcrClock) {
        m_pcrClockUs = fallbackPtsUs;
        m_havePcrClock = true;
      }
      if (!m_loggedPcrClock) {
        m_loggedPcrClock = true;
        daemonLog(LOG_INFO,
          "HLS segment clock locked to MPEG-TS PCR pid=0x%04x timing=source-validated sparsePcrCompatible=1",
          m_pcrPid);
      }
      return m_pcrClockUs;
    }

    if (tsPacketHasDiscontinuityIndicator(packet)) {
      m_lastPcrRaw27 = pcrRaw27;
      ++m_pcrResets;
      return rebasePcrClockFromSourceLocked(sourceDeltaUs);
    }

    static const uint64_t PCR_WRAP_27 = (1ULL << 33) * 300ULL;
    uint64_t delta27 = 0;
    if (pcrRaw27 >= m_lastPcrRaw27) {
      delta27 = pcrRaw27 - m_lastPcrRaw27;
    } else if (m_lastPcrRaw27 - pcrRaw27 > PCR_WRAP_27 / 2) {
      delta27 = PCR_WRAP_27 - m_lastPcrRaw27 + pcrRaw27;
    } else {
      ++m_pcrBackwards;
      ++m_pcrResets;
      m_lastPcrRaw27 = pcrRaw27;
      return rebasePcrClockFromSourceLocked(sourceDeltaUs);
    }
    m_lastPcrRaw27 = pcrRaw27;

    const int64_t deltaUs = static_cast<int64_t>((delta27 + 13ULL) / 27ULL);
    if (deltaUs > m_pcrGapMaxUs) m_pcrGapMaxUs = deltaUs;
    if (deltaUs >= 500000LL) ++m_pcrGapOver500ms;
    if (deltaUs >= 1000000LL) ++m_pcrGapOver1000ms;

    bool accepted = deltaUs >= 0 && deltaUs <= HLS_PCR_ABSOLUTE_MAX_FORWARD_US;
    bool sourceConfirmed = false;
    if (accepted && deltaUs > HLS_PCR_FAST_CADENCE_MAX_US) {
      accepted = false;
      if (sourceDeltaUs > 0) {
        int64_t toleranceUs = sourceDeltaUs / 2;
        if (toleranceUs < HLS_PCR_SOURCE_TOLERANCE_MIN_US) {
          toleranceUs = HLS_PCR_SOURCE_TOLERANCE_MIN_US;
        }
        if (toleranceUs > HLS_PCR_SOURCE_TOLERANCE_MAX_US) {
          toleranceUs = HLS_PCR_SOURCE_TOLERANCE_MAX_US;
        }
        const int64_t differenceUs = deltaUs >= sourceDeltaUs
          ? deltaUs - sourceDeltaUs : sourceDeltaUs - deltaUs;
        if (differenceUs <= toleranceUs) {
          accepted = true;
          sourceConfirmed = true;
        }
      }
      // The source timestamp can be shared by many PCR packets in one appsink
      // block. In that case there is no useful source delta, so still accept a
      // monotonic gap that fits within the configured segment plus headroom.
      if (!accepted && deltaUs <= pcrUnconfirmedGapLimitUs()) {
        accepted = true;
      }
    }

    if (!accepted) {
      ++m_pcrResets;
      return rebasePcrClockFromSourceLocked(sourceDeltaUs);
    }

    if (deltaUs > HLS_PCR_FAST_CADENCE_MAX_US) {
      ++m_pcrSparseAccepted;
      if (sourceConfirmed) ++m_pcrSourceConfirmed;
    }
    m_pcrClockUs += deltaUs;
    return m_pcrClockUs;
  }

  void startCurrentLocked(int64_t ptsUs) {
    m_current.clear();
    appendPsiPrefixLocked();
    m_currentStartUs = ptsUs;
    m_currentLastUs = ptsUs;
  }

  void appendPsiPrefixLocked() {
    if (!m_patPacket.empty()) {
      m_current.insert(m_current.end(), m_patPacket.begin(), m_patPacket.end());
    }
    if (!m_pmtPacket.empty()) {
      m_current.insert(m_current.end(), m_pmtPacket.begin(), m_pmtPacket.end());
    }
  }

  void finalizeCurrentLocked(int64_t endUs, const char* cutReason) {
    if (m_current.size() < TS_PACKET_SIZE) {
      m_current.clear();
      return;
    }
    int64_t durationUs = endUs > m_currentStartUs
      ? endUs - m_currentStartUs
      : static_cast<int64_t>(m_targetDuration) * 1000000LL;
    const unsigned roundedDuration =
      static_cast<unsigned>((durationUs + 500000LL) / 1000000LL);

    // HiSilicon can report the first sparse PCR only after the next access PES.
    // This can make the cold-start segment span two GOPs even though all later
    // predictive cuts are correct.  While the embedded card is visible, discard
    // at most two such leading segments rather than publishing media that exceeds
    // the session's fixed EXT-X-TARGETDURATION.
    if (m_bootstrapEnabled && m_bootstrapSessionActive && m_segments.empty() &&
        m_sequence == 0 && roundedDuration > m_playlistTargetDuration &&
        m_startupOversizedSegmentsDropped < HLS_MAX_OVERSIZED_STARTUP_DISCARDS) {
      ++m_startupOversizedSegmentsDropped;
      daemonLog(LOG_WARNING,
        "Discarded oversized HLS startup segment duration=%.3f playlistTarget=%u attempt=%llu; bootstrap remains active",
        static_cast<double>(durationUs) / 1000000.0, m_playlistTargetDuration,
        static_cast<unsigned long long>(m_startupOversizedSegmentsDropped));
      m_current.clear(); // retain capacity for the next real segment
      return;
    }

    HlsSegment segment;
    segment.sequence = ++m_sequence;
    std::ostringstream name;
    name << m_baseName << "-" << m_generation << "-"
         << std::setw(5) << std::setfill('0') << segment.sequence << ".ts";
    segment.name = name.str();
    segment.duration = static_cast<double>(durationUs) / 1000000.0;
    std::shared_ptr<std::vector<unsigned char> > data(new std::vector<unsigned char>());
    data->swap(m_current);
    segment.data = data;
    m_segments.push_back(segment);
    if (roundedDuration > m_playlistTargetDuration) {
      daemonLog(LOG_WARNING,
        "HLS segment duration %.3f exceeds fixed playlist target=%u; increase %s",
        segment.duration, m_playlistTargetDuration, HLS_PLAYLIST_TARGET_DURATION_ENV);
    }
    while (m_segments.size() > m_maxSegments) {
      // Reuse the oldest immutable segment buffer when no HTTP worker still
      // references it. This moves its retained capacity back into m_current,
      // avoiding a roughly 1 MiB free/allocate/grow cycle every segment.
      std::shared_ptr<const std::vector<unsigned char> > retired =
        std::move(m_segments.front().data);
      m_segments.pop_front();
      if (m_current.capacity() == 0 && retired && retired.use_count() == 1) {
        std::shared_ptr<std::vector<unsigned char> > reusable =
          std::const_pointer_cast<std::vector<unsigned char> >(retired);
        reusable->clear();
        m_current.swap(*reusable);
        ++m_recycledBuffers;
      }
    }
    const bool logSegment = segment.sequence <= HLS_SEGMENT_LOG_FIRST ||
      sequenceHitsInterval(segment.sequence, HLS_SEGMENT_LOG_INTERVAL);
    if (logSegment) {
      daemonLog(LOG_INFO, "HLS buffered segment %s duration=%.3f size=%u count=%u playlistTarget=%u codec=%s boundary=pes+rai/hevc-irap clock=%s cut=%s",
        m_segments.back().name.c_str(), m_segments.back().duration,
        static_cast<unsigned>(m_segments.back().data ? m_segments.back().data->size() : 0),
        static_cast<unsigned>(m_segments.size()), m_playlistTargetDuration,
        tsVideoCodecName(m_videoCodec),
        m_havePcrClock ? "pcr" : "fallback",
        cutReason ? cutReason : "unknown");
    }
  }

  void updatePsiCache(const unsigned char* packet) {
    uint16_t pid = tsPacketPid(packet);
    if (pid == 0x0000) {
      m_patPacket.assign(packet, packet + TS_PACKET_SIZE);
      uint16_t pmtPid = 0x1fff;
      if (parsePatPmtPid(packet, pmtPid)) m_pmtPid = pmtPid;
    } else if (pid == m_pmtPid) {
      m_pmtPacket.assign(packet, packet + TS_PACKET_SIZE);
      uint16_t videoPid = 0x1fff;
      TsVideoCodec videoCodec = TsVideoCodec::Unknown;
      if (parsePmtVideoInfo(packet, m_pmtPid, videoPid, videoCodec) &&
          (videoPid != m_videoPid || videoCodec != m_videoCodec)) {
        m_videoPid = videoPid;
        m_videoCodec = videoCodec;
        m_videoScanner.setCodec(videoCodec);
        daemonLog(LOG_INFO,
          "HLS segment ring found %s video pid=0x%04x streamType=0x%02x requested=%s",
          videoCodec == TsVideoCodec::H265 ? "H265/HEVC" : "H264/AVC",
          m_videoPid, videoCodec == TsVideoCodec::H265 ? 0x24 : 0x1b,
          tsVideoCodecName(m_expectedVideoCodec));
        if (!m_loggedCodecMismatch && m_expectedVideoCodec != TsVideoCodec::Unknown &&
            m_expectedVideoCodec != m_videoCodec) {
          m_loggedCodecMismatch = true;
          daemonLog(LOG_WARNING,
            "Requested video codec %s but encoder MPEG-TS PMT reports %s; check /proc/stb/encoder/*/vcodec_choices and apply",
            tsVideoCodecName(m_expectedVideoCodec), tsVideoCodecName(m_videoCodec));
        }
      }
      uint16_t pcrPid = 0x1fff;
      if (parsePmtPcrPid(packet, m_pmtPid, pcrPid) && pcrPid != m_pcrPid) {
        m_pcrPid = pcrPid;
        m_havePcrRaw = false;
        m_havePcrSourceTime = false;
      }
    }
  }

  mutable std::mutex m_mutex;
  bool m_running = false;
  std::string m_baseName = "stream";
  std::string m_generation;
  bool m_bootstrapEnabled = true;
  TsVideoCodec m_bootstrapDefaultCodec = TsVideoCodec::H264;
  int m_bootstrapDefaultWidth = 1280;
  int m_bootstrapDefaultHeight = 720;
  const EmbeddedBootstrapAsset* m_bootstrapAsset = NULL;
  bool m_bootstrapSessionActive = false;
  uint64_t m_bootstrapSession = 0;
  uint64_t m_liveBootstrapSession = 0;
  std::string m_bootstrapGeneration;
  std::string m_bootstrapNamePrefix;
  int64_t m_bootstrapStartMonoUs = 0;
  uint64_t m_bootstrapHighestPublished = 0;
  uint64_t m_liveSequenceOffset = 0;
  bool m_liveSequenceOffsetSet = false;
  bool m_bootstrapTransitionUsed = false;
  uint64_t m_bootstrapPlaylistResponses = 0;
  mutable uint64_t m_bootstrapSegmentResponses = 0;
  mutable uint64_t m_bootstrapRebasedSegmentResponses = 0;
  uint64_t m_bootstrapRestartsSuppressed = 0;
  uint64_t m_startupOversizedSegmentsDropped = 0;
  unsigned m_targetDuration = DEFAULT_HLS_TARGET_DURATION_SECONDS;
  unsigned m_playlistTargetDuration = DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS;
  size_t m_playlistSegments = DEFAULT_HLS_PLAYLIST_SEGMENTS;
  size_t m_startupPrefillSegments = HLS_MIN_STARTUP_PREFILL_SEGMENTS;
  double m_preferredStartBehindSeconds =
    static_cast<double>(HLS_PREFERRED_START_TARGET_DURATIONS) *
    DEFAULT_HLS_PLAYLIST_TARGET_DURATION_SECONDS;
  size_t m_maxSegments = HLS_MAX_BUFFERED_SEGMENTS;
  unsigned m_sequence = 0;
  int64_t m_currentStartUs = 0;
  int64_t m_currentLastUs = 0;
  uint16_t m_pmtPid = 0x1fff;
  uint16_t m_videoPid = 0x1fff;
  TsVideoCodec m_expectedVideoCodec = TsVideoCodec::H264;
  TsVideoCodec m_videoCodec = TsVideoCodec::Unknown;
  VideoPesNalScanner m_videoScanner;
  bool m_loggedCodecMismatch = false;
  bool m_loggedH265Access = false;
  uint64_t m_raiAccessPoints = 0;
  uint64_t m_nalAccessPoints = 0;
  uint64_t m_h265AccessWithoutRai = 0;
  uint64_t m_h265IrapWithConfig = 0;
  uint64_t m_h265IrapMissingConfig = 0;
  uint64_t m_h265ConfigPrefixCuts = 0;
  uint64_t m_h265RaiOnlyPes = 0;
  uint16_t m_pcrPid = 0x1fff;
  bool m_havePcrRaw = false;
  bool m_havePcrClock = false;
  bool m_havePcrSourceTime = false;
  uint64_t m_lastPcrRaw27 = 0;
  int64_t m_lastPcrSourceUs = 0;
  int64_t m_pcrClockUs = 0;
  uint64_t m_pcrCount = 0;
  int64_t m_pcrGapMaxUs = 0;
  uint64_t m_pcrGapOver500ms = 0;
  uint64_t m_pcrGapOver1000ms = 0;
  uint64_t m_pcrResets = 0;
  uint64_t m_pcrBackwards = 0;
  uint64_t m_pcrSparseAccepted = 0;
  uint64_t m_pcrSourceConfirmed = 0;
  uint64_t m_pcrSourceRebases = 0;
  uint64_t m_fallbackClockPackets = 0;
  bool m_loggedPcrClock = false;
  bool m_haveLastAccessUs = false;
  int64_t m_lastAccessUs = 0;
  int64_t m_currentAccessStartUs = 0;
  int64_t m_accessGapMaxUs = 0;
  uint64_t m_targetCuts = 0;
  uint64_t m_predictiveCuts = 0;
  uint64_t m_h264SparsePredictiveCuts = 0;
  std::vector<unsigned char> m_patPacket;
  std::vector<unsigned char> m_pmtPacket;
  std::vector<unsigned char> m_current;
  std::vector<unsigned char> m_pending;
  int64_t m_pendingPtsUs = 0;
  std::vector<unsigned char> m_startCandidate;
  bool m_startCandidateActive = false;
  int64_t m_startCandidateUs = 0;
  std::vector<unsigned char> m_startConfigPrefix;
  int64_t m_startConfigPrefixUs = 0;
  uint8_t m_startConfigPrefixMask = 0;
  bool m_haveVideoPesStart = false;
  size_t m_videoPesStartOffset = 0;
  int64_t m_videoPesStartUs = 0;
  bool m_videoPesRandomSeen = false;
  bool m_videoPesRaiSeen = false;
  bool m_accessConfigActive = false;
  uint8_t m_accessConfigMask = 0;
  size_t m_accessConfigOffset = 0;
  int64_t m_accessConfigUs = 0;
  uint64_t m_recycledBuffers = 0;
  std::deque<HlsSegment> m_segments;
};

class HlsHttpServer {
public:
  ~HlsHttpServer() {
    stop();
  }

  bool start(const std::string& playlistName, unsigned port, HlsSegmentBuffer* segmentBuffer,
             UriParametersCallback uriCallback, void* uriCallbackData,
             HlsClientCountCallback clientCallback, void* clientCallbackData,
             HlsExplicitStopCallback explicitStopCallback, void* explicitStopCallbackData) {
    stop();
    int fd = ::socket(AF_INET6, SOCK_STREAM, 0);
    if (fd < 0) return false;

    int no = 0;
    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &no, sizeof(no));

    sockaddr_in6 addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    addr.sin6_port = htons(static_cast<uint16_t>(port));

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
      ::close(fd);
      return false;
    }
    if (::listen(fd, 32) < 0) {
      ::close(fd);
      return false;
    }

    {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_playlistName = playlistName;
      m_segmentBuffer = segmentBuffer;
      m_fd = fd;
      m_running = true;
      m_uriCallback = uriCallback;
      m_uriCallbackData = uriCallbackData;
      m_clientCallback = clientCallback;
      m_clientCallbackData = clientCallbackData;
      m_explicitStopCallback = explicitStopCallback;
      m_explicitStopCallbackData = explicitStopCallbackData;
      m_lastUriParameters.clear();
      m_stoppedClientRequests.clear();
      m_jobs.clear();
      m_activeSockets.clear();
      resetStatsLocked();
    }

    try {
      m_workers.reserve(HLS_HTTP_WORKER_COUNT);
      for (unsigned i = 0; i < HLS_HTTP_WORKER_COUNT; ++i) {
        m_workers.push_back(std::thread(&HlsHttpServer::workerLoop, this));
      }
      m_thread = std::thread(&HlsHttpServer::run, this);
    } catch (...) {
      stop();
      return false;
    }
    return true;
  }

  void stop() {
    int fd = -1;
    HlsClientCountCallback clientCallback = NULL;
    void* clientCallbackData = NULL;
    bool hadClients = false;
    bool hadServer = false;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      hadServer = m_running || m_fd >= 0 || m_thread.joinable() || !m_workers.empty();
      m_running = false;
      fd = m_fd;
      m_fd = -1;
      m_uriCallback = NULL;
      m_uriCallbackData = NULL;
      m_lastUriParameters.clear();
      m_segmentBuffer = NULL;
      clientCallback = m_clientCallback;
      clientCallbackData = m_clientCallbackData;
      hadClients = !m_recentClients.empty();
      m_recentClients.clear();
      m_stoppedClientRequests.clear();
      m_clientCallback = NULL;
      m_clientCallbackData = NULL;
      m_explicitStopCallback = NULL;
      m_explicitStopCallbackData = NULL;

      // Wake workers blocked in recv()/send() and discard clients that have not
      // yet reached a worker. Keeping this under the mutex prevents an fd from
      // being closed and reused between the active-set check and shutdown().
      for (std::vector<int>::const_iterator it = m_activeSockets.begin(); it != m_activeSockets.end(); ++it) {
        ::shutdown(*it, SHUT_RDWR);
      }
      for (std::deque<ClientJob>::iterator it = m_jobs.begin(); it != m_jobs.end(); ++it) {
        ::shutdown(it->fd, SHUT_RDWR);
        ::close(it->fd);
      }
      m_jobs.clear();
    }
    m_jobAvailable.notify_all();

    if (fd >= 0) {
      ::shutdown(fd, SHUT_RDWR);
      ::close(fd);
    }
    if (m_thread.joinable()) {
      m_thread.join();
    }
    for (std::vector<std::thread>::iterator it = m_workers.begin(); it != m_workers.end(); ++it) {
      if (it->joinable()) it->join();
    }
    m_workers.clear();

    if (hadClients && clientCallback) clientCallback(0, "", clientCallbackData);
    if (hadServer) logStats("server-stop");
  }

  bool running() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_running;
  }

  void logStats(const char* reason) const {
    uint64_t connections = 0;
    uint64_t requests = 0;
    uint64_t playlists = 0;
    uint64_t segments = 0;
    uint64_t bootstrapSegments = 0;
    uint64_t fragmented = 0;
    uint64_t malformed = 0;
    uint64_t rejected = 0;
    uint64_t sendFailures = 0;
    uint64_t sendOver20ms = 0;
    uint64_t sendOver100ms = 0;
    uint64_t sendOver500ms = 0;
    int64_t sendMaxUs = 0;
    size_t peakActive = 0;
    size_t peakQueued = 0;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      connections = m_connectionsAccepted;
      requests = m_requestsHandled;
      playlists = m_playlistRequests;
      segments = m_segmentRequests;
      bootstrapSegments = m_bootstrapSegmentRequests;
      fragmented = m_fragmentedRequests;
      malformed = m_malformedRequests;
      rejected = m_rejectedConnections;
      sendFailures = m_segmentSendFailures;
      sendOver20ms = m_segmentSendOver20ms;
      sendOver100ms = m_segmentSendOver100ms;
      sendOver500ms = m_segmentSendOver500ms;
      sendMaxUs = m_segmentSendMaxUs;
      peakActive = m_peakActive;
      peakQueued = m_peakQueued;
    }
    daemonLog(LOG_INFO,
      "HLS HTTP stats reason=%s workers=%u connections=%llu requests=%llu playlists=%llu segments=%llu bootstrapSegments=%llu fragmented=%llu malformed=%llu rejected=%llu peakActive=%u peakQueued=%u segmentSendMax=%.3fms over20ms=%llu over100ms=%llu over500ms=%llu sendFailures=%llu",
      reason ? reason : "snapshot", HLS_HTTP_WORKER_COUNT,
      static_cast<unsigned long long>(connections),
      static_cast<unsigned long long>(requests),
      static_cast<unsigned long long>(playlists),
      static_cast<unsigned long long>(segments),
      static_cast<unsigned long long>(bootstrapSegments),
      static_cast<unsigned long long>(fragmented),
      static_cast<unsigned long long>(malformed),
      static_cast<unsigned long long>(rejected),
      static_cast<unsigned>(peakActive),
      static_cast<unsigned>(peakQueued),
      static_cast<double>(sendMaxUs) / 1000.0,
      static_cast<unsigned long long>(sendOver20ms),
      static_cast<unsigned long long>(sendOver100ms),
      static_cast<unsigned long long>(sendOver500ms),
      static_cast<unsigned long long>(sendFailures));
  }

private:
  static const int CLIENT_TTL_SECONDS = 60;
  static const int STOPPED_CLIENT_REQUEST_TTL_SECONDS = 10;

  struct ClientJob {
    int fd;
    std::string host;
  };

  void resetStatsLocked() {
    m_connectionsAccepted = 0;
    m_requestsHandled = 0;
    m_playlistRequests = 0;
    m_segmentRequests = 0;
    m_bootstrapSegmentRequests = 0;
    m_fragmentedRequests = 0;
    m_malformedRequests = 0;
    m_rejectedConnections = 0;
    m_segmentSendFailures = 0;
    m_segmentSendOver20ms = 0;
    m_segmentSendOver100ms = 0;
    m_segmentSendOver500ms = 0;
    m_segmentSendMaxUs = 0;
    m_peakActive = 0;
    m_peakQueued = 0;
  }

  void run() {
    for (;;) {
      int fd;
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (!m_running || m_fd < 0) return;
        fd = m_fd;
      }
      fd_set readfds;
      FD_ZERO(&readfds);
      FD_SET(fd, &readfds);
      timeval timeout;
      timeout.tv_sec = 1;
      timeout.tv_usec = 0;
      int ready = ::select(fd + 1, &readfds, NULL, NULL, &timeout);
      if (ready < 0) {
        if (errno == EINTR) continue;
        std::lock_guard<std::mutex> lock(m_mutex);
        if (!m_running) return;
        continue;
      }
      if (ready == 0) {
        pruneRecentClients();
        continue;
      }
      sockaddr_storage clientAddr;
      socklen_t clientLen = sizeof(clientAddr);
      int client = ::accept(fd, reinterpret_cast<sockaddr*>(&clientAddr), &clientLen);
      if (client < 0) {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (!m_running) return;
        continue;
      }
      setClientSocketOptions(client);
      std::string host = clientName(clientAddr);
      bool queued = false;
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_running && m_jobs.size() < HLS_HTTP_MAX_PENDING_CLIENTS) {
          ClientJob job;
          job.fd = client;
          job.host = host;
          m_jobs.push_back(std::move(job));
          ++m_connectionsAccepted;
          if (m_jobs.size() > m_peakQueued) m_peakQueued = m_jobs.size();
          queued = true;
        } else if (m_running) {
          ++m_rejectedConnections;
        }
      }
      if (queued) {
        m_jobAvailable.notify_one();
      } else {
        ::shutdown(client, SHUT_RDWR);
        ::close(client);
      }
    }
  }

  void workerLoop() {
    for (;;) {
      ClientJob job;
      job.fd = -1;
      {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_jobAvailable.wait(lock, [this] { return !m_running || !m_jobs.empty(); });
        if (m_jobs.empty()) {
          if (!m_running) return;
          continue;
        }
        job = std::move(m_jobs.front());
        m_jobs.pop_front();
        m_activeSockets.push_back(job.fd);
        if (m_activeSockets.size() > m_peakActive) m_peakActive = m_activeSockets.size();
      }

      try {
        handleClient(job.fd, job.host);
      } catch (...) {
        daemonLog(LOG_WARNING, "Unhandled HLS HTTP client exception");
      }

      {
        std::lock_guard<std::mutex> lock(m_mutex);
        std::vector<int>::iterator active = std::find(m_activeSockets.begin(), m_activeSockets.end(), job.fd);
        if (active != m_activeSockets.end()) m_activeSockets.erase(active);
        ::close(job.fd);
      }
    }
  }

  static void setClientSocketOptions(int client) {
    int yes = 1;
    timeval timeout;
    timeout.tv_sec = 15;
    timeout.tv_usec = 0;
    ::setsockopt(client, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    ::setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    ::setsockopt(client, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  }

  static std::string clientName(const sockaddr_storage& addr) {
    char host[INET6_ADDRSTRLEN];
    std::memset(host, 0, sizeof(host));
    if (addr.ss_family == AF_INET) {
      const sockaddr_in* in = reinterpret_cast<const sockaddr_in*>(&addr);
      if (::inet_ntop(AF_INET, &in->sin_addr, host, sizeof(host))) return host;
    } else if (addr.ss_family == AF_INET6) {
      const sockaddr_in6* in6 = reinterpret_cast<const sockaddr_in6*>(&addr);
      if (IN6_IS_ADDR_V4MAPPED(&in6->sin6_addr)) {
        in_addr in4;
        std::memcpy(&in4, &in6->sin6_addr.s6_addr[12], sizeof(in4));
        if (::inet_ntop(AF_INET, &in4, host, sizeof(host))) return host;
      }
      if (::inet_ntop(AF_INET6, &in6->sin6_addr, host, sizeof(host))) return host;
    }
    return "";
  }

  static bool sendAll(int fd, const char* data, size_t size) {
    while (size > 0) {
      ssize_t written = ::send(fd, data, size, MSG_NOSIGNAL);
      if (written < 0 && errno == EINTR) continue;
      if (written <= 0) return false;
      data += written;
      size -= static_cast<size_t>(written);
    }
    return true;
  }

  static std::string contentType(const std::string& path) {
    if (path.size() >= 5 && path.substr(path.size() - 5) == ".m3u8") return "application/vnd.apple.mpegurl";
    if (path.size() >= 3 && path.substr(path.size() - 3) == ".ts") return "video/mp2t";
    return "application/octet-stream";
  }

  static bool endsWith(const std::string& value, const char* suffix) {
    size_t suffixLen = std::strlen(suffix);
    return value.size() >= suffixLen &&
           value.compare(value.size() - suffixLen, suffixLen, suffix) == 0;
  }

  static void appendCorsHeaders(std::ostringstream& header) {
    header << "Access-Control-Allow-Origin: *\r\n"
           << "Access-Control-Allow-Methods: GET, HEAD, DELETE, OPTIONS\r\n"
           << "Access-Control-Allow-Headers: Range, Authorization, Content-Type, X-Requested-With\r\n"
           << "Access-Control-Expose-Headers: Content-Length, Content-Type\r\n";
  }

  static bool sendContent(int client, int code, const char* text, const std::string& type,
                          const char* body, size_t bodyLen, bool headOnly, bool cacheable) {
    std::ostringstream header;
    header << "HTTP/1.1 " << code << " " << text << "\r\n"
           << "Content-Type: " << type << "\r\n"
           << "Content-Length: " << bodyLen << "\r\n";
    appendCorsHeaders(header);
    if (cacheable) {
      header << "Cache-Control: public, max-age=60\r\n";
    } else {
      header << "Cache-Control: no-store, no-cache, must-revalidate\r\n"
             << "Pragma: no-cache\r\n"
             << "Expires: 0\r\n";
    }
    header << "Connection: close\r\n\r\n";
    std::string headerText = header.str();
    if (!sendAll(client, headerText.c_str(), headerText.size())) return false;
    if (headOnly) return true;
    return sendAll(client, body, bodyLen);
  }

  static bool readHttpRequest(int client, std::string& request, unsigned& recvCalls, bool& tooLarge) {
    request.clear();
    request.reserve(2048);
    recvCalls = 0;
    tooLarge = false;
    char chunk[2048];
    while (request.size() < HLS_HTTP_MAX_REQUEST_BYTES) {
      const size_t remaining = HLS_HTTP_MAX_REQUEST_BYTES - request.size();
      const size_t wanted = std::min(remaining, sizeof(chunk));
      ssize_t len = ::recv(client, chunk, wanted, 0);
      if (len < 0 && errno == EINTR) continue;
      if (len <= 0) return false;
      ++recvCalls;
      request.append(chunk, static_cast<size_t>(len));
      if (request.find("\r\n\r\n") != std::string::npos ||
          request.find("\n\n") != std::string::npos) {
        return true;
      }
    }
    tooLarge = true;
    return false;
  }

  void recordRequest(bool fragmented) {
    std::lock_guard<std::mutex> lock(m_mutex);
    ++m_requestsHandled;
    if (fragmented) ++m_fragmentedRequests;
  }

  void recordMalformedRequest() {
    std::lock_guard<std::mutex> lock(m_mutex);
    ++m_malformedRequests;
  }

  void recordPathRequest(bool playlist, bool segment) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (playlist) ++m_playlistRequests;
    if (segment) ++m_segmentRequests;
  }

  void recordBootstrapSegmentRequest() {
    std::lock_guard<std::mutex> lock(m_mutex);
    ++m_bootstrapSegmentRequests;
  }

  void recordSegmentSend(int64_t elapsedUs, bool sent) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (elapsedUs > m_segmentSendMaxUs) m_segmentSendMaxUs = elapsedUs;
    if (elapsedUs >= 20000LL) ++m_segmentSendOver20ms;
    if (elapsedUs >= 100000LL) ++m_segmentSendOver100ms;
    if (elapsedUs >= 500000LL) ++m_segmentSendOver500ms;
    if (!sent) ++m_segmentSendFailures;
  }

  void handleClient(int client, const std::string& clientHost) {
    std::string request;
    unsigned recvCalls = 0;
    bool tooLarge = false;
    if (!readHttpRequest(client, request, recvCalls, tooLarge)) {
      if (tooLarge) {
        recordMalformedRequest();
        daemonLog(LOG_WARNING, "HLS HTTP request too large client=%s bytes=%u",
          clientHost.c_str(), static_cast<unsigned>(request.size()));
        sendStatus(client, 431, "Request Header Fields Too Large", "text/plain", "Request too large\n", false);
      }
      return;
    }
    recordRequest(recvCalls > 1);

    std::istringstream input(request);
    std::string requestLine;
    std::getline(input, requestLine);
    if (!requestLine.empty() && requestLine[requestLine.size() - 1] == '\r') {
      requestLine.erase(requestLine.size() - 1);
    }
    std::istringstream firstLine(requestLine);
    std::string method;
    std::string uri;
    std::string version;
    firstLine >> method >> uri >> version;
    if (method.empty() || uri.empty() || version.empty()) {
      recordMalformedRequest();
      daemonLog(LOG_WARNING, "Malformed HLS HTTP request client=%s", clientHost.c_str());
      sendStatus(client, 400, "Bad Request", "text/plain", "Bad Request\n", false);
      return;
    }
    if (method == "OPTIONS") {
      sendStatus(client, 204, "No Content", "text/plain", "", true);
      return;
    }
    if (method != "GET" && method != "HEAD" && method != "DELETE") {
      sendStatus(client, 405, "Method Not Allowed", "text/plain", "Method Not Allowed\n", method == "HEAD");
      return;
    }
    std::string playlistName;
    HlsSegmentBuffer* segmentBuffer = NULL;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      playlistName = m_playlistName;
      segmentBuffer = m_segmentBuffer;
    }

    std::string parameters;
    size_t query = uri.find('?');
    if (query != std::string::npos) {
      parameters = uri.substr(query + 1);
      uri = uri.substr(0, query);
    }
    if (uri.empty() || uri == "/") uri = "/" + playlistName;
    if (uri.find("..") != std::string::npos) {
      sendStatus(client, 403, "Forbidden", "text/plain", "Forbidden\n", method == "HEAD");
      return;
    }
    while (!uri.empty() && uri[0] == '/') uri.erase(uri.begin());

    if (method == "DELETE") {
      if (uri != playlistName) {
        sendStatus(client, 404, "Not Found", "text/plain", "Not Found\n", false);
        return;
      }
      const bool wasActive = removeClient(clientHost, parameters);
      const bool stopped = requestExplicitStop(clientHost);
      daemonLog(stopped ? LOG_INFO : LOG_WARNING,
        "HLS explicit stop client=%s active=%d completed=%d",
        clientHost.c_str(), wasActive ? 1 : 0, stopped ? 1 : 0);
      if (stopped) {
        sendStatus(client, 204, "No Content", "text/plain", "", true);
      } else {
        sendStatus(client, 503, "Service Unavailable", "text/plain",
          "Timed out waiting for HLS source stop\n", false);
      }
      return;
    }

    if (!segmentBuffer) {
      sendStatus(client, 503, "Service Unavailable", "text/plain", "HLS segmenter not running\n", method == "HEAD");
      return;
    }

    if (endsWith(uri, ".m3u8")) {
      if (!clientRequestAllowed(clientHost, parameters)) {
        sendStatus(client, 410, "Gone", "text/plain", "HLS client session stopped\n", method == "HEAD");
        return;
      }
      const bool parametersChanged = notifyUriParameters(parameters);
      bool clientAccepted = false;
      const bool firstActiveClient = noteClient(clientHost, parameters, clientAccepted);
      if (!clientAccepted) {
        sendStatus(client, 410, "Gone", "text/plain", "HLS client session stopped\n", method == "HEAD");
        return;
      }
      if (firstActiveClient || parametersChanged) {
        segmentBuffer->beginBootstrapSession(parameters);
      }
      recordPathRequest(true, false);
      std::string body = segmentBuffer->playlist(uri);
      if (!sendContent(client, 200, "OK", contentType(uri), body.c_str(), body.size(), method == "HEAD", false)) {
        daemonLog(LOG_WARNING, "HLS playlist send failed client=%s", clientHost.c_str());
      }
      return;
    }
    if (endsWith(uri, ".ts")) {
      recordPathRequest(false, true);
      HlsSegmentPayload segment;
      if (!segmentBuffer->getSegment(uri, segment)) {
        daemonLog(LOG_WARNING, "HLS segment not found client=%s name='%s'", clientHost.c_str(), uri.c_str());
        sendStatus(client, 404, "Not Found", "text/plain", "Not Found\n", method == "HEAD");
        return;
      }
      if (segment.bootstrap) recordBootstrapSegmentRequest();
      const char* body = segment.size == 0 || !segment.data
        ? "" : reinterpret_cast<const char*>(segment.data);
      timeval sendStart;
      timeval sendEnd;
      gettimeofday(&sendStart, NULL);
      const bool sent = sendContent(client, 200, "OK", contentType(uri), body, segment.size, method == "HEAD", true);
      gettimeofday(&sendEnd, NULL);
      const int64_t elapsedUs =
        (static_cast<int64_t>(sendEnd.tv_sec) - static_cast<int64_t>(sendStart.tv_sec)) * 1000000LL +
        (static_cast<int64_t>(sendEnd.tv_usec) - static_cast<int64_t>(sendStart.tv_usec));
      recordSegmentSend(elapsedUs, sent);
      if (!sent) {
        daemonLog(LOG_WARNING, "HLS segment send failed client=%s name='%s' size=%u elapsed=%ldms",
          clientHost.c_str(), uri.c_str(), static_cast<unsigned>(segment.size),
          static_cast<long>(elapsedUs / 1000LL));
      } else if (elapsedUs >= HLS_HTTP_SLOW_RESPONSE_MS * 1000LL) {
        daemonLog(LOG_WARNING, "HLS slow segment response client=%s name='%s' size=%u elapsed=%ldms",
          clientHost.c_str(), uri.c_str(), static_cast<unsigned>(segment.size),
          static_cast<long>(elapsedUs / 1000LL));
      }
      return;
    }

    sendStatus(client, 404, "Not Found", "text/plain", "Not Found\n", method == "HEAD");
  }

  void sendStatus(int client, int code, const char* text, const char* type, const char* body, bool headOnly) {
    size_t bodyLen = std::strlen(body);
    std::ostringstream header;
    header << "HTTP/1.1 " << code << " " << text << "\r\n"
           << "Content-Type: " << type << "\r\n"
           << "Content-Length: " << bodyLen << "\r\n";
    appendCorsHeaders(header);
    header << "Connection: close\r\n\r\n";
    std::string headerText = header.str();
    sendAll(client, headerText.c_str(), headerText.size());
    if (!headOnly) sendAll(client, body, bodyLen);
  }

  bool notifyUriParameters(const std::string& parameters) {
    if (parameters.empty()) return false;
    UriParametersCallback callback = NULL;
    void* callbackData = NULL;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      callback = m_uriCallback;
      callbackData = m_uriCallbackData;
      if (m_lastUriParameters == parameters) return false;
      m_lastUriParameters = parameters;
    }
    if (callback) callback(parameters.c_str(), callbackData);
    return true;
  }

  static std::string clientRequestKey(const std::string& client, const std::string& parameters) {
    return client + "\n" + parameters;
  }

  bool stoppedClientRequestLocked(const std::string& client, const std::string& parameters, time_t now) {
    std::map<std::string, time_t>::iterator it =
      m_stoppedClientRequests.find(clientRequestKey(client, parameters));
    if (it == m_stoppedClientRequests.end()) return false;
    if (now - it->second > STOPPED_CLIENT_REQUEST_TTL_SECONDS) {
      m_stoppedClientRequests.erase(it);
      return false;
    }
    return true;
  }

  bool clientRequestAllowed(const std::string& client, const std::string& parameters) {
    const std::string name = client.empty() ? "unknown" : client;
    std::lock_guard<std::mutex> lock(m_mutex);
    return !stoppedClientRequestLocked(name, parameters, std::time(NULL));
  }

  bool noteClient(const std::string& client, const std::string& parameters, bool& accepted) {
    HlsClientCountCallback callback = NULL;
    void* callbackData = NULL;
    bool added = false;
    bool firstActiveClient = false;
    int before = 0;
    int count = 0;
    std::string name = client.empty() ? "unknown" : client;
    std::vector<std::string> removedClients;
    accepted = false;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (!m_running) return false;
      before = static_cast<int>(m_recentClients.size());
      time_t now = std::time(NULL);
      if (stoppedClientRequestLocked(name, parameters, now)) return false;
      accepted = true;
      pruneRecentClientsLocked(now, &removedClients);
      firstActiveClient = m_recentClients.empty();
      added = m_recentClients.find(name) == m_recentClients.end();
      m_recentClients[name] = now;
      count = static_cast<int>(m_recentClients.size());
      callback = m_clientCallback;
      callbackData = m_clientCallbackData;
    }
    if (callback) {
      int signalCount = before;
      for (std::vector<std::string>::const_iterator it = removedClients.begin(); it != removedClients.end(); ++it) {
        if (signalCount > 0) --signalCount;
        callback(signalCount, it->c_str(), callbackData);
      }
      if (added) callback(count, name.c_str(), callbackData);
    }
    return firstActiveClient && added;
  }

  bool removeClient(const std::string& client, const std::string& parameters) {
    HlsClientCountCallback callback = NULL;
    void* callbackData = NULL;
    bool removed = false;
    int count = 0;
    std::string name = client.empty() ? "unknown" : client;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      std::map<std::string, time_t>::iterator it = m_recentClients.find(name);
      if (it != m_recentClients.end()) {
        m_recentClients.erase(it);
        removed = true;
      }
      m_stoppedClientRequests[clientRequestKey(name, parameters)] = std::time(NULL);
      count = static_cast<int>(m_recentClients.size());
      if (m_recentClients.empty()) m_lastUriParameters.clear();
      callback = m_clientCallback;
      callbackData = m_clientCallbackData;
    }
    if (callback) callback(count, name.c_str(), callbackData);
    return removed;
  }

  bool requestExplicitStop(const std::string& client) {
    HlsExplicitStopCallback callback = NULL;
    void* callbackData = NULL;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      callback = m_explicitStopCallback;
      callbackData = m_explicitStopCallbackData;
    }
    return !callback || callback(client.c_str(), callbackData);
  }

  void pruneRecentClients() {
    HlsClientCountCallback callback = NULL;
    void* callbackData = NULL;
    int before = 0;
    int count = 0;
    std::vector<std::string> removedClients;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (!m_running && m_recentClients.empty()) return;
      before = static_cast<int>(m_recentClients.size());
      pruneRecentClientsLocked(std::time(NULL), &removedClients);
      count = static_cast<int>(m_recentClients.size());
      callback = m_clientCallback;
      callbackData = m_clientCallbackData;
    }
    if (!callback) return;
    int signalCount = before;
    for (std::vector<std::string>::const_iterator it = removedClients.begin(); it != removedClients.end(); ++it) {
      if (signalCount > count) --signalCount;
      callback(signalCount, it->c_str(), callbackData);
    }
  }

  void pruneRecentClientsLocked(time_t now, std::vector<std::string>* removedClients = NULL) {
    for (std::map<std::string, time_t>::iterator it = m_recentClients.begin(); it != m_recentClients.end(); ) {
      if (now - it->second > CLIENT_TTL_SECONDS) {
        if (removedClients) removedClients->push_back(it->first);
        m_recentClients.erase(it++);
      } else {
        ++it;
      }
    }
    for (std::map<std::string, time_t>::iterator it = m_stoppedClientRequests.begin();
         it != m_stoppedClientRequests.end(); ) {
      if (now - it->second > STOPPED_CLIENT_REQUEST_TTL_SECONDS) {
        m_stoppedClientRequests.erase(it++);
      } else {
        ++it;
      }
    }
    if (m_recentClients.empty()) m_lastUriParameters.clear();
  }

  mutable std::mutex m_mutex;
  std::thread m_thread;
  std::vector<std::thread> m_workers;
  std::condition_variable m_jobAvailable;
  std::deque<ClientJob> m_jobs;
  std::vector<int> m_activeSockets;
  std::string m_playlistName;
  int m_fd = -1;
  bool m_running = false;
  HlsSegmentBuffer* m_segmentBuffer = NULL;
  UriParametersCallback m_uriCallback = NULL;
  void* m_uriCallbackData = NULL;
  std::string m_lastUriParameters;
  HlsClientCountCallback m_clientCallback = NULL;
  void* m_clientCallbackData = NULL;
  HlsExplicitStopCallback m_explicitStopCallback = NULL;
  void* m_explicitStopCallbackData = NULL;
  std::map<std::string, time_t> m_recentClients;
  std::map<std::string, time_t> m_stoppedClientRequests;

  uint64_t m_connectionsAccepted = 0;
  uint64_t m_requestsHandled = 0;
  uint64_t m_playlistRequests = 0;
  uint64_t m_segmentRequests = 0;
  uint64_t m_bootstrapSegmentRequests = 0;
  uint64_t m_fragmentedRequests = 0;
  uint64_t m_malformedRequests = 0;
  uint64_t m_rejectedConnections = 0;
  uint64_t m_segmentSendFailures = 0;
  uint64_t m_segmentSendOver20ms = 0;
  uint64_t m_segmentSendOver100ms = 0;
  uint64_t m_segmentSendOver500ms = 0;
  int64_t m_segmentSendMaxUs = 0;
  size_t m_peakActive = 0;
  size_t m_peakQueued = 0;
};
class QueryAwareRTSPServer : public RTSPServer {
public:
  static QueryAwareRTSPServer* createNew(UsageEnvironment& env, Port ourPort,
                                         UserAuthenticationDatabase* authDatabase,
                                         UriParametersCallback uriCallback,
                                         void* uriCallbackData,
                                         unsigned reclamationSeconds = 65) {
    int ourSocketIPv4 = setUpOurSocket(env, ourPort, AF_INET);
    int ourSocketIPv6 = setUpOurSocket(env, ourPort, AF_INET6);
    if (ourSocketIPv4 < 0 && ourSocketIPv6 < 0) return NULL;
    return new QueryAwareRTSPServer(env, ourSocketIPv4, ourSocketIPv6, ourPort,
      authDatabase, reclamationSeconds, uriCallback, uriCallbackData);
  }

  virtual void lookupServerMediaSession(char const* streamName,
                                        lookupServerMediaSessionCompletionFunc* completionFunc,
                                        void* completionClientData,
                                        Boolean isFirstLookupInSession = True) {
    std::string normalized = streamName ? streamName : "";
    size_t query = normalized.find('?');
    if (query != std::string::npos) {
      std::string parameters = normalized.substr(query + 1);
      normalized.erase(query);
      if (!parameters.empty() && m_uriCallback) {
        m_uriCallback(parameters.c_str(), m_uriCallbackData);
      }
    }
    RTSPServer::lookupServerMediaSession(normalized.c_str(), completionFunc, completionClientData, isFirstLookupInSession);
  }

protected:
  QueryAwareRTSPServer(UsageEnvironment& env, int ourSocketIPv4, int ourSocketIPv6, Port ourPort,
                       UserAuthenticationDatabase* authDatabase, unsigned reclamationSeconds,
                       UriParametersCallback uriCallback, void* uriCallbackData)
    : RTSPServer(env, ourSocketIPv4, ourSocketIPv6, ourPort, authDatabase, reclamationSeconds),
      m_uriCallback(uriCallback),
      m_uriCallbackData(uriCallbackData) {
  }

private:
  UriParametersCallback m_uriCallback;
  void* m_uriCallbackData;
};

struct GstFrame {
  std::shared_ptr<const std::vector<unsigned char> > data;
  timeval pts;
  unsigned sequence = 0;
  bool containsPat = false;
  bool containsVideoRandomAccess = false;

  size_t size() const {
    return data ? data->size() : 0;
  }
};

static int64_t timevalToUs(const timeval& value) {
  return static_cast<int64_t>(value.tv_sec) * 1000000LL + value.tv_usec;
}

static timeval usToTimeval(int64_t value) {
  timeval result;
  result.tv_sec = static_cast<time_t>(value / 1000000LL);
  result.tv_usec = static_cast<suseconds_t>(value % 1000000LL);
  if (result.tv_usec < 0) {
    result.tv_usec += 1000000;
    --result.tv_sec;
  }
  return result;
}

// Lightweight, allocation-free integrity monitor for the MPEG-TS stream that
// is shared by HLS and RTSP.  It does not alter the stream; it records whether
// visible artifacts already exist in the input as TEI/continuity/PCR errors.
class MpegTsIntegrityMonitor {
public:
  MpegTsIntegrityMonitor() {
    reset();
  }

  void reset() {
    m_pendingSize = 0;
    std::memset(m_lastContinuity, 0, sizeof(m_lastContinuity));
    std::memset(m_haveContinuity, 0, sizeof(m_haveContinuity));
    m_inputBytes = 0;
    m_packets = 0;
    m_syncLosses = 0;
    m_droppedBytes = 0;
    m_malformedPackets = 0;
    m_teiPackets = 0;
    m_scrambledPackets = 0;
    m_continuityErrors = 0;
    m_duplicatePayloadPackets = 0;
    m_discontinuities = 0;
    m_patPackets = 0;
    m_pmtPackets = 0;
    m_randomAccessPackets = 0;
    m_pmtPid = 0x1fff;
    m_videoPid = 0x1fff;
    m_videoCodec = TsVideoCodec::Unknown;
    m_firstContinuityErrorPid = 0x1fff;
    m_lastContinuityErrorPid = 0x1fff;
    m_lastTeiPid = 0x1fff;
    m_pcrPid = 0x1fff;
    m_havePcr = false;
    m_lastPcr27 = 0;
    m_pcrCount = 0;
    m_pcrBackwards = 0;
    m_pcrGapMaxUs = 0;
    m_pcrGapOver500ms = 0;
    m_pcrGapOver1000ms = 0;
  }

  void push(const unsigned char* data, size_t size) {
    if (!data || !size) return;
    m_inputBytes += size;
    size_t offset = 0;

    if (m_pendingSize) {
      const size_t needed = TS_PACKET_SIZE - m_pendingSize;
      const size_t take = std::min(needed, size);
      std::memcpy(m_pending + m_pendingSize, data, take);
      m_pendingSize += take;
      offset += take;
      if (m_pendingSize < TS_PACKET_SIZE) return;
      if (m_pending[0] == 0x47) {
        processPacket(m_pending);
      } else {
        ++m_syncLosses;
        m_droppedBytes += TS_PACKET_SIZE;
      }
      m_pendingSize = 0;
    }

    if (offset >= size) return;
    size_t sync = findTsSync(data + offset, size - offset);
    if (sync == static_cast<size_t>(-1)) {
      ++m_syncLosses;
      m_droppedBytes += size - offset;
      return;
    }
    if (sync) {
      ++m_syncLosses;
      m_droppedBytes += sync;
      offset += sync;
    }

    while (offset + TS_PACKET_SIZE <= size) {
      const unsigned char* packet = data + offset;
      if (packet[0] != 0x47) {
        size_t next = findTsSync(data + offset + 1, size - offset - 1);
        ++m_syncLosses;
        if (next == static_cast<size_t>(-1)) {
          m_droppedBytes += size - offset;
          return;
        }
        m_droppedBytes += 1 + next;
        offset += 1 + next;
        continue;
      }
      processPacket(packet);
      offset += TS_PACKET_SIZE;
    }

    if (offset < size) {
      const size_t tail = size - offset;
      if (data[offset] == 0x47 && tail < TS_PACKET_SIZE) {
        std::memcpy(m_pending, data + offset, tail);
        m_pendingSize = tail;
      } else {
        ++m_syncLosses;
        m_droppedBytes += tail;
      }
    }
  }

  void logStats(const char* reason) const {
    daemonLog(LOG_INFO,
      "MPEG-TS integrity reason=%s packets=%llu inputBytes=%llu syncLosses=%llu droppedBytes=%llu malformed=%llu tei=%llu scrambled=%llu ccErrors=%llu duplicatePayload=%llu discontinuities=%llu firstCcPid=0x%04x lastCcPid=0x%04x lastTeiPid=0x%04x pat=%llu pmt=%llu videoPid=0x%04x codec=%s randomAccess=%llu pcrPid=0x%04x pcrCount=%llu pcrGapMax=%.3fms over500ms=%llu over1000ms=%llu pcrBackwards=%llu",
      reason ? reason : "unknown",
      static_cast<unsigned long long>(m_packets),
      static_cast<unsigned long long>(m_inputBytes),
      static_cast<unsigned long long>(m_syncLosses),
      static_cast<unsigned long long>(m_droppedBytes),
      static_cast<unsigned long long>(m_malformedPackets),
      static_cast<unsigned long long>(m_teiPackets),
      static_cast<unsigned long long>(m_scrambledPackets),
      static_cast<unsigned long long>(m_continuityErrors),
      static_cast<unsigned long long>(m_duplicatePayloadPackets),
      static_cast<unsigned long long>(m_discontinuities),
      m_firstContinuityErrorPid,
      m_lastContinuityErrorPid,
      m_lastTeiPid,
      static_cast<unsigned long long>(m_patPackets),
      static_cast<unsigned long long>(m_pmtPackets),
      m_videoPid,
      tsVideoCodecName(m_videoCodec),
      static_cast<unsigned long long>(m_randomAccessPackets),
      m_pcrPid,
      static_cast<unsigned long long>(m_pcrCount),
      static_cast<double>(m_pcrGapMaxUs) / 1000.0,
      static_cast<unsigned long long>(m_pcrGapOver500ms),
      static_cast<unsigned long long>(m_pcrGapOver1000ms),
      static_cast<unsigned long long>(m_pcrBackwards));
  }

private:
  static size_t findTsSync(const unsigned char* data, size_t size) {
    for (size_t sync = 0; sync < TS_PACKET_SIZE && sync < size; ++sync) {
      if (data[sync] != 0x47) continue;
      bool aligned = true;
      for (size_t probe = sync; probe < size && probe < sync + TS_PACKET_SIZE * 3; probe += TS_PACKET_SIZE) {
        if (data[probe] != 0x47) {
          aligned = false;
          break;
        }
      }
      if (aligned) return sync;
    }
    return static_cast<size_t>(-1);
  }

  static bool packetDiscontinuity(const unsigned char* packet) {
    const uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
    if (adaptationControl != 2 && adaptationControl != 3) return false;
    const uint8_t length = packet[4];
    return length > 0 && length <= 183 && (packet[5] & 0x80) != 0;
  }

  void processPacket(const unsigned char* packet) {
    if (!packet || packet[0] != 0x47) {
      ++m_malformedPackets;
      return;
    }
    ++m_packets;
    const uint16_t pid = tsPacketPid(packet);
    if (packet[1] & 0x80) {
      ++m_teiPackets;
      m_lastTeiPid = pid;
    }
    if ((packet[3] & 0xc0) != 0) ++m_scrambledPackets;

    const uint8_t adaptationControl = (packet[3] >> 4) & 0x03;
    if (adaptationControl == 0) {
      ++m_malformedPackets;
      return;
    }
    const bool hasPayload = adaptationControl == 1 || adaptationControl == 3;
    const bool hasAdaptation = adaptationControl == 2 || adaptationControl == 3;
    const bool discontinuity = packetDiscontinuity(packet);
    if (discontinuity) {
      ++m_discontinuities;
      if (pid < 8192) m_haveContinuity[pid] = 0;
    }

    if (pid != 0x1fff && pid < 8192 && hasPayload) {
      const uint8_t continuity = packet[3] & 0x0f;
      if (m_haveContinuity[pid] && !discontinuity) {
        const uint8_t expected = static_cast<uint8_t>((m_lastContinuity[pid] + 1) & 0x0f);
        if (continuity == m_lastContinuity[pid]) {
          ++m_duplicatePayloadPackets;
        } else if (continuity != expected) {
          ++m_continuityErrors;
          if (m_firstContinuityErrorPid == 0x1fff) m_firstContinuityErrorPid = pid;
          m_lastContinuityErrorPid = pid;
        }
      }
      m_lastContinuity[pid] = continuity;
      m_haveContinuity[pid] = 1;
    }

    if (pid == 0x0000 && tsPacketPayloadUnitStart(packet)) {
      ++m_patPackets;
      uint16_t pmtPid = 0x1fff;
      if (parsePatPmtPid(packet, pmtPid)) m_pmtPid = pmtPid;
    } else if (pid == m_pmtPid && tsPacketPayloadUnitStart(packet)) {
      ++m_pmtPackets;
      uint16_t videoPid = 0x1fff;
      TsVideoCodec videoCodec = TsVideoCodec::Unknown;
      if (parsePmtVideoInfo(packet, m_pmtPid, videoPid, videoCodec)) {
        m_videoPid = videoPid;
        m_videoCodec = videoCodec;
      }
    }
    if (pid == m_videoPid && tsPacketHasRandomAccessIndicator(packet)) {
      ++m_randomAccessPackets;
    }

    if (!hasAdaptation) return;
    const uint8_t adaptationLength = packet[4];
    if (adaptationLength < 7 || adaptationLength > 183 || (packet[5] & 0x10) == 0) return;

    const uint64_t pcrBase =
      (static_cast<uint64_t>(packet[6]) << 25) |
      (static_cast<uint64_t>(packet[7]) << 17) |
      (static_cast<uint64_t>(packet[8]) << 9) |
      (static_cast<uint64_t>(packet[9]) << 1) |
      (static_cast<uint64_t>(packet[10]) >> 7);
    const uint64_t pcrExtension = static_cast<uint64_t>(((packet[10] & 0x01) << 8) | packet[11]);
    const uint64_t pcr27 = pcrBase * 300ULL + pcrExtension;
    ++m_pcrCount;

    if (!m_havePcr || m_pcrPid != pid || discontinuity) {
      m_pcrPid = pid;
      m_lastPcr27 = pcr27;
      m_havePcr = true;
      return;
    }

    static const uint64_t PCR_WRAP_27 = (1ULL << 33) * 300ULL;
    uint64_t delta = 0;
    if (pcr27 >= m_lastPcr27) {
      delta = pcr27 - m_lastPcr27;
    } else if (m_lastPcr27 - pcr27 > PCR_WRAP_27 / 2) {
      delta = pcr27 + PCR_WRAP_27 - m_lastPcr27;
    } else {
      ++m_pcrBackwards;
      m_lastPcr27 = pcr27;
      return;
    }
    m_lastPcr27 = pcr27;
    const int64_t gapUs = static_cast<int64_t>(delta / 27ULL);
    if (gapUs > m_pcrGapMaxUs) m_pcrGapMaxUs = gapUs;
    if (gapUs >= 500000LL) ++m_pcrGapOver500ms;
    if (gapUs >= 1000000LL) ++m_pcrGapOver1000ms;
  }

  unsigned char m_pending[TS_PACKET_SIZE];
  size_t m_pendingSize = 0;
  uint8_t m_lastContinuity[8192];
  uint8_t m_haveContinuity[8192];
  uint64_t m_inputBytes = 0;
  uint64_t m_packets = 0;
  uint64_t m_syncLosses = 0;
  uint64_t m_droppedBytes = 0;
  uint64_t m_malformedPackets = 0;
  uint64_t m_teiPackets = 0;
  uint64_t m_scrambledPackets = 0;
  uint64_t m_continuityErrors = 0;
  uint64_t m_duplicatePayloadPackets = 0;
  uint64_t m_discontinuities = 0;
  uint64_t m_patPackets = 0;
  uint64_t m_pmtPackets = 0;
  uint64_t m_randomAccessPackets = 0;
  uint16_t m_pmtPid = 0x1fff;
  uint16_t m_videoPid = 0x1fff;
  TsVideoCodec m_videoCodec = TsVideoCodec::Unknown;
  uint16_t m_firstContinuityErrorPid = 0x1fff;
  uint16_t m_lastContinuityErrorPid = 0x1fff;
  uint16_t m_lastTeiPid = 0x1fff;
  uint16_t m_pcrPid = 0x1fff;
  bool m_havePcr = false;
  uint64_t m_lastPcr27 = 0;
  uint64_t m_pcrCount = 0;
  uint64_t m_pcrBackwards = 0;
  int64_t m_pcrGapMaxUs = 0;
  uint64_t m_pcrGapOver500ms = 0;
  uint64_t m_pcrGapOver1000ms = 0;
};

class GstTsBuffer {
public:
  GstTsBuffer() {
    m_pending.reserve(TS_PACKET_SIZE);
  }

  void clear() {
    std::lock_guard<std::mutex> lock(m_mutex);
    clearLocked(true);
  }

  void setEnabled(bool enabled) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_enabled == enabled) return;
    if (enabled) {
      clearLocked(true);
      resetStatsLocked();
      m_enabled = true;
    } else {
      m_enabled = false;
      clearLocked(true);
    }
  }

  void logStats(const char* reason) {
    uint64_t pushCalls;
    uint64_t inputBytes;
    uint64_t pushedFrames;
    uint64_t pushedBytes;
    uint64_t popCalls;
    uint64_t popHits;
    uint64_t popMisses;
    uint64_t popBytes;
    uint64_t skippedFrames;
    uint64_t evictedFrames;
    uint64_t recycledBuffers;
    uint64_t allocatedBuffers;
    uint64_t syncLosses;
    uint64_t droppedBytes;
    size_t maxBufferBytes;
    size_t maxFrames;
    int64_t pushMaxUs;
    int64_t pushLockWaitMaxUs;
    int64_t popMaxUs;
    int64_t popLockWaitMaxUs;
    uint64_t wakeEventsTriggered;
    uint64_t wakeEventsCoalesced;
    size_t maxWakeObservers;
    uint16_t videoPid;
    TsVideoCodec videoCodec;
    uint64_t nalAccessPoints;
    uint64_t accessWithoutRai;
    uint64_t malformedPes;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (!m_statsDirty || m_statsLogged) return;
      m_statsLogged = true;
      pushCalls = m_pushCalls;
      inputBytes = m_inputBytes;
      pushedFrames = m_pushedFrames;
      pushedBytes = m_pushedBytes;
      popCalls = m_popCalls;
      popHits = m_popHits;
      popMisses = m_popMisses;
      popBytes = m_popBytes;
      skippedFrames = m_skippedFrames;
      evictedFrames = m_evictedFrames;
      recycledBuffers = m_recycledBuffers;
      allocatedBuffers = m_allocatedBuffers;
      syncLosses = m_syncLosses;
      droppedBytes = m_droppedBytes;
      maxBufferBytes = m_maxBufferBytes;
      maxFrames = m_maxFrames;
      pushMaxUs = m_pushMaxUs;
      pushLockWaitMaxUs = m_pushLockWaitMaxUs;
      popMaxUs = m_popMaxUs;
      popLockWaitMaxUs = m_popLockWaitMaxUs;
      wakeEventsTriggered = m_wakeEventsTriggered;
      wakeEventsCoalesced = m_wakeEventsCoalesced;
      maxWakeObservers = m_maxWakeObservers;
      videoPid = m_videoPid;
      videoCodec = m_videoCodec;
      nalAccessPoints = m_nalAccessPoints;
      accessWithoutRai = m_accessWithoutRai;
      malformedPes = m_videoScanner.malformedPes();
    }
    daemonLog(LOG_INFO,
      "RTSP buffer stats reason=%s pushes=%llu inputBytes=%llu frames=%llu frameBytes=%llu pops=%llu hits=%llu misses=%llu popBytes=%llu skipped=%llu evicted=%llu recycled=%llu allocated=%llu syncLosses=%llu droppedBytes=%llu maxBufferBytes=%u maxFrames=%u pushMax=%.3fms pushLockWaitMax=%.3fms popMax=%.3fms popLockWaitMax=%.3fms wakeTriggered=%llu wakeCoalesced=%llu maxObservers=%u videoPid=0x%04x codec=%s nalAccess=%llu noRai=%llu nalMalformedPes=%llu zeroCopyRead=1 eventDriven=1 hotPathInfoLogs=0",
      reason ? reason : "unknown",
      static_cast<unsigned long long>(pushCalls),
      static_cast<unsigned long long>(inputBytes),
      static_cast<unsigned long long>(pushedFrames),
      static_cast<unsigned long long>(pushedBytes),
      static_cast<unsigned long long>(popCalls),
      static_cast<unsigned long long>(popHits),
      static_cast<unsigned long long>(popMisses),
      static_cast<unsigned long long>(popBytes),
      static_cast<unsigned long long>(skippedFrames),
      static_cast<unsigned long long>(evictedFrames),
      static_cast<unsigned long long>(recycledBuffers),
      static_cast<unsigned long long>(allocatedBuffers),
      static_cast<unsigned long long>(syncLosses),
      static_cast<unsigned long long>(droppedBytes),
      static_cast<unsigned>(maxBufferBytes),
      static_cast<unsigned>(maxFrames),
      static_cast<double>(pushMaxUs) / 1000.0,
      static_cast<double>(pushLockWaitMaxUs) / 1000.0,
      static_cast<double>(popMaxUs) / 1000.0,
      static_cast<double>(popLockWaitMaxUs) / 1000.0,
      static_cast<unsigned long long>(wakeEventsTriggered),
      static_cast<unsigned long long>(wakeEventsCoalesced),
      static_cast<unsigned>(maxWakeObservers),
      videoPid,
      tsVideoCodecName(videoCodec),
      static_cast<unsigned long long>(nalAccessPoints),
      static_cast<unsigned long long>(accessWithoutRai),
      static_cast<unsigned long long>(malformedPes));
  }

  void registerWakeup(TaskScheduler* scheduler, EventTriggerId triggerId, void* clientData) {
    if (!scheduler || triggerId == 0 || !clientData) return;
    std::lock_guard<std::mutex> lock(m_mutex);
    for (std::vector<RtspWakeup>::const_iterator it = m_wakeups.begin(); it != m_wakeups.end(); ++it) {
      if (it->triggerId == triggerId && it->clientData == clientData) return;
    }
    RtspWakeup wakeup;
    wakeup.scheduler = scheduler;
    wakeup.triggerId = triggerId;
    wakeup.clientData = clientData;
    m_wakeups.push_back(wakeup);
    if (m_wakeups.size() > m_maxWakeObservers) m_maxWakeObservers = m_wakeups.size();
  }

  void unregisterWakeup(EventTriggerId triggerId, void* clientData) {
    std::lock_guard<std::mutex> lock(m_mutex);
    for (std::vector<RtspWakeup>::iterator it = m_wakeups.begin(); it != m_wakeups.end(); ++it) {
      if (it->triggerId == triggerId && it->clientData == clientData) {
        m_wakeups.erase(it);
        return;
      }
    }
  }

  bool wakeupHandled(EventTriggerId triggerId, void* clientData) {
    std::lock_guard<std::mutex> lock(m_mutex);
    for (std::vector<RtspWakeup>::iterator it = m_wakeups.begin(); it != m_wakeups.end(); ++it) {
      if (it->triggerId == triggerId && it->clientData == clientData) {
        const bool coalesced = it->coalesced;
        it->pending = false;
        it->coalesced = false;
        return coalesced;
      }
    }
    return false;
  }

  void push(const unsigned char* data, size_t size, const timeval& pts) {
    if (!data || !size) return;
    timeval pushStart;
    timeval lockAcquired;
    gettimeofday(&pushStart, NULL);
    std::unique_lock<std::mutex> lock(m_mutex);
    gettimeofday(&lockAcquired, NULL);
    if (!m_enabled) return;

    const unsigned sequenceBefore = m_sequence;
    m_statsDirty = true;
    m_statsLogged = false;
    ++m_pushCalls;
    m_inputBytes += size;
    const int64_t lockWaitUs = timevalToUs(lockAcquired) - timevalToUs(pushStart);
    if (lockWaitUs > m_pushLockWaitMaxUs) m_pushLockWaitMaxUs = lockWaitUs;

    size_t offset = 0;
    if (!m_pending.empty()) {
      const size_t needed = TS_PACKET_SIZE - m_pending.size();
      const size_t take = std::min(needed, size);
      m_pending.insert(m_pending.end(), data, data + take);
      offset += take;
      if (m_pending.size() < TS_PACKET_SIZE) {
        finishPushTimingLocked(pushStart);
        return;
      }
      if (m_pending[0] == 0x47) {
        pushAlignedLocked(&m_pending[0], TS_PACKET_SIZE, m_pendingPts);
      } else {
        ++m_syncLosses;
        m_droppedBytes += m_pending.size();
      }
      m_pending.clear();
    }

    if (offset < size) {
      size_t sync = findTsSync(data + offset, size - offset);
      if (sync != static_cast<size_t>(-1)) {
        if (sync) {
          ++m_syncLosses;
          m_droppedBytes += sync;
          offset += sync;
        }
        const size_t complete = ((size - offset) / TS_PACKET_SIZE) * TS_PACKET_SIZE;
        if (complete) {
          pushAlignedLocked(data + offset, complete, pts);
          offset += complete;
        }
        if (offset < size && data[offset] == 0x47) {
          m_pending.assign(data + offset, data + size);
          m_pendingPts = pts;
        } else if (offset < size) {
          ++m_syncLosses;
          m_droppedBytes += size - offset;
        }
      } else {
        ++m_syncLosses;
        m_droppedBytes += size - offset;
      }
    }

    while (!m_frames.empty() &&
           (m_frames.size() > RTSP_BUFFER_MAX_FRAMES || m_bufferBytes > RTSP_BUFFER_MAX_BYTES)) {
      retireOldestLocked();
    }
    if (m_bufferBytes > m_maxBufferBytes) m_maxBufferBytes = m_bufferBytes;
    if (m_frames.size() > m_maxFrames) m_maxFrames = m_frames.size();
    if (m_sequence != sequenceBefore) notifyWakeupsLocked();
    finishPushTimingLocked(pushStart);
  }

  bool popAfter(unsigned& sequence, GstFrame& out, unsigned* skippedFrames = NULL) {
    if (skippedFrames) *skippedFrames = 0;
    timeval popStart;
    timeval lockAcquired;
    gettimeofday(&popStart, NULL);
    std::unique_lock<std::mutex> lock(m_mutex);
    gettimeofday(&lockAcquired, NULL);
    ++m_popCalls;
    m_statsDirty = true;
    m_statsLogged = false;
    const int64_t lockWaitUs = timevalToUs(lockAcquired) - timevalToUs(popStart);
    if (lockWaitUs > m_popLockWaitMaxUs) m_popLockWaitMaxUs = lockWaitUs;

    if (m_frames.empty()) {
      ++m_popMisses;
      finishPopTimingLocked(popStart);
      return false;
    }

    const unsigned firstSequence = m_frames.front().sequence;
    size_t index = 0;
    if (sequence >= firstSequence) {
      const uint64_t candidate = static_cast<uint64_t>(sequence) - firstSequence + 1ULL;
      if (candidate >= m_frames.size()) {
        ++m_popMisses;
        finishPopTimingLocked(popStart);
        return false;
      }
      index = static_cast<size_t>(candidate);
    }

    const GstFrame& selected = m_frames[index];
    if (sequence != 0 && selected.sequence > sequence + 1) {
      const unsigned skipped = selected.sequence - (sequence + 1);
      if (skippedFrames) *skippedFrames = skipped;
      m_skippedFrames += skipped;
    }
    out = selected; // shared_ptr copy only; no large MPEG-TS buffer copy
    sequence = selected.sequence;
    ++m_popHits;
    m_popBytes += selected.size();
    finishPopTimingLocked(popStart);
    return true;
  }

  unsigned latestSequence() {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_sequence;
  }

  unsigned joinSequence() {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_joinSequence;
  }

  unsigned joinRandomAccessSequence() {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_joinRandomAccessSequence;
  }

  bool haveJoinPoint() {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_haveJoinPoint;
  }

private:
  struct RtspWakeup {
    TaskScheduler* scheduler = NULL;
    EventTriggerId triggerId = 0;
    void* clientData = NULL;
    bool pending = false;
    bool coalesced = false;
  };

  void notifyWakeupsLocked() {
    for (std::vector<RtspWakeup>::iterator it = m_wakeups.begin(); it != m_wakeups.end(); ++it) {
      if (!it->scheduler || it->triggerId == 0 || !it->clientData) continue;
      if (it->pending) {
        it->coalesced = true;
        ++m_wakeEventsCoalesced;
        continue;
      }
      it->pending = true;
      ++m_wakeEventsTriggered;
      it->scheduler->triggerEvent(it->triggerId, it->clientData);
    }
  }

  static size_t findTsSync(const unsigned char* data, size_t size) {
    for (size_t sync = 0; sync < TS_PACKET_SIZE && sync < size; ++sync) {
      if (data[sync] != 0x47) continue;
      bool aligned = true;
      for (size_t probe = sync; probe < size && probe < sync + TS_PACKET_SIZE * 3; probe += TS_PACKET_SIZE) {
        if (data[probe] != 0x47) {
          aligned = false;
          break;
        }
      }
      if (aligned) return sync;
    }
    return static_cast<size_t>(-1);
  }

  void resetStatsLocked() {
    m_statsDirty = false;
    m_statsLogged = false;
    m_pushCalls = 0;
    m_inputBytes = 0;
    m_pushedFrames = 0;
    m_pushedBytes = 0;
    m_popCalls = 0;
    m_popHits = 0;
    m_popMisses = 0;
    m_popBytes = 0;
    m_skippedFrames = 0;
    m_evictedFrames = 0;
    m_recycledBuffers = 0;
    m_allocatedBuffers = 0;
    m_syncLosses = 0;
    m_droppedBytes = 0;
    m_maxBufferBytes = 0;
    m_maxFrames = 0;
    m_pushMaxUs = 0;
    m_pushLockWaitMaxUs = 0;
    m_popMaxUs = 0;
    m_popLockWaitMaxUs = 0;
    m_wakeEventsTriggered = 0;
    m_wakeEventsCoalesced = 0;
    m_maxWakeObservers = m_wakeups.size();
    m_nalAccessPoints = 0;
    m_accessWithoutRai = 0;
  }

  void clearLocked(bool releaseRecyclePool) {
    m_frames.clear();
    m_pending.clear();
    if (releaseRecyclePool) m_recyclePool.clear();
    m_bufferBytes = 0;
    ++m_sequence;
    m_joinSequence = m_sequence;
    m_lastVideoPesStartSequence = 0;
    m_joinRandomAccessSequence = 0;
    m_haveJoinPoint = false;
    m_loggedFirstJoin = false;
    m_pmtPid = 0x1fff;
    m_videoPid = 0x1fff;
    m_videoCodec = TsVideoCodec::Unknown;
    m_videoScanner.reset(TsVideoCodec::Unknown);
    m_videoPesRaiSeen = false;
  }

  void finishPushTimingLocked(const timeval& start) {
    timeval end;
    gettimeofday(&end, NULL);
    const int64_t elapsed = timevalToUs(end) - timevalToUs(start);
    if (elapsed > m_pushMaxUs) m_pushMaxUs = elapsed;
  }

  void finishPopTimingLocked(const timeval& start) {
    timeval end;
    gettimeofday(&end, NULL);
    const int64_t elapsed = timevalToUs(end) - timevalToUs(start);
    if (elapsed > m_popMaxUs) m_popMaxUs = elapsed;
  }

  std::shared_ptr<std::vector<unsigned char> > acquireBufferLocked() {
    if (!m_recyclePool.empty()) {
      std::shared_ptr<std::vector<unsigned char> > buffer = m_recyclePool.back();
      m_recyclePool.pop_back();
      buffer->clear();
      ++m_recycledBuffers;
      return buffer;
    }
    ++m_allocatedBuffers;
    return std::shared_ptr<std::vector<unsigned char> >(new std::vector<unsigned char>());
  }

  void retireOldestLocked() {
    if (m_frames.empty()) return;
    const unsigned retiredSequence = m_frames.front().sequence;
    const size_t retiredSize = m_frames.front().size();
    std::shared_ptr<const std::vector<unsigned char> > retired = std::move(m_frames.front().data);
    m_frames.pop_front();
    if (retiredSequence == m_lastVideoPesStartSequence) m_lastVideoPesStartSequence = 0;
    if (retiredSize <= m_bufferBytes) m_bufferBytes -= retiredSize;
    else m_bufferBytes = 0;
    ++m_evictedFrames;
    if (retired && retired.use_count() == 1 && m_recyclePool.size() < 4) {
      std::shared_ptr<std::vector<unsigned char> > reusable =
        std::const_pointer_cast<std::vector<unsigned char> >(retired);
      reusable->clear();
      m_recyclePool.push_back(reusable);
    }
  }

  bool frameSequenceAvailableLocked(unsigned sequence) const {
    if (!sequence || m_frames.empty()) return false;
    return sequence >= m_frames.front().sequence && sequence <= m_frames.back().sequence;
  }

  void setJoinPointLocked(unsigned randomAccessSequence) {
    if (!frameSequenceAvailableLocked(randomAccessSequence)) return;

    unsigned patSequence = 0;
    for (std::deque<GstFrame>::const_reverse_iterator it = m_frames.rbegin();
         it != m_frames.rend(); ++it) {
      if (it->sequence > randomAccessSequence) continue;
      if (it->containsPat) {
        patSequence = it->sequence;
        break;
      }
    }
    m_joinSequence = patSequence ? patSequence - 1 : randomAccessSequence - 1;
    m_joinRandomAccessSequence = randomAccessSequence;
    m_haveJoinPoint = true;
    if (!m_loggedFirstJoin) {
      m_loggedFirstJoin = true;
      daemonLog(LOG_INFO,
        "RTSP buffer acquired video join sequence=%u join=%u pat=%u ra=%u videoPid=0x%04x codec=%s bufferBytes=%u frames=%u boundary=pes+rai/hevc-irap zeroCopyRead=1",
        randomAccessSequence, m_joinSequence, patSequence, m_joinRandomAccessSequence,
        m_videoPid, tsVideoCodecName(m_videoCodec),
        static_cast<unsigned>(m_bufferBytes), static_cast<unsigned>(m_frames.size()));
    }
  }

  bool markFrameRandomAccessLocked(unsigned sequence) {
    if (!frameSequenceAvailableLocked(sequence)) return false;
    const size_t index = static_cast<size_t>(sequence - m_frames.front().sequence);
    if (index >= m_frames.size()) return false;
    m_frames[index].containsVideoRandomAccess = true;
    setJoinPointLocked(sequence);
    return true;
  }

  void pushAlignedLocked(const unsigned char* data, size_t size, const timeval& pts) {
    size_t firstPatOffset = static_cast<size_t>(-1);
    size_t firstRandomAccessBoundary = static_cast<size_t>(-1);
    size_t latestVideoPesOffset = static_cast<size_t>(-1);
    bool randomAccessNeedsPreviousPes = false;
    unsigned previousPesSequenceForRandomAccess = 0;

    // Scan TS headers once.  Split the stored block at PAT, the first random
    // access PES, and the latest video PES start.  Remembering that final PES
    // start lets an RAI in the next appsink block still join at the complete
    // PES header without buffering or copying the full PES.
    for (size_t offset = 0; offset + TS_PACKET_SIZE <= size; offset += TS_PACKET_SIZE) {
      const unsigned char* packet = data + offset;
      if (packet[0] != 0x47) break;
      const uint16_t pid = tsPacketPid(packet);
      if (pid == 0x0000 && tsPacketPayloadUnitStart(packet)) {
        if (firstPatOffset == static_cast<size_t>(-1)) firstPatOffset = offset;
        uint16_t pmtPid = 0x1fff;
        if (parsePatPmtPid(packet, pmtPid)) m_pmtPid = pmtPid;
      } else if (pid == m_pmtPid && tsPacketPayloadUnitStart(packet)) {
        uint16_t videoPid = 0x1fff;
        TsVideoCodec videoCodec = TsVideoCodec::Unknown;
        if (parsePmtVideoInfo(packet, m_pmtPid, videoPid, videoCodec)) {
          if (videoPid != m_videoPid || videoCodec != m_videoCodec) {
            m_videoPid = videoPid;
            m_videoCodec = videoCodec;
            m_videoScanner.setCodec(videoCodec);
          }
        }
      }

      if (pid == m_videoPid) {
        if (tsPacketPayloadUnitStart(packet)) {
          latestVideoPesOffset = offset;
          m_videoScanner.beginPes();
          m_videoPesRaiSeen = false;
        }
        const bool rai = tsPacketHasRandomAccessIndicator(packet);
        if (rai) m_videoPesRaiSeen = true;
        const VideoPesScanUpdate scan = m_videoScanner.feedTsPacket(packet);
        if (scan.newRandomAccess) {
          ++m_nalAccessPoints;
          if (!m_videoPesRaiSeen) ++m_accessWithoutRai;
        }
        const bool accessPoint = rai ||
          (m_videoCodec == TsVideoCodec::H265 && scan.newRandomAccess);
        if (firstRandomAccessBoundary == static_cast<size_t>(-1) &&
            accessPoint) {
          if (latestVideoPesOffset != static_cast<size_t>(-1)) {
            firstRandomAccessBoundary = latestVideoPesOffset;
          } else if (frameSequenceAvailableLocked(m_lastVideoPesStartSequence)) {
            // The PES header was in the previous appsink block.  Mark that
            // retained frame only after this block is also queued, so a client
            // can never observe a join prefix without the following RAI packet.
            firstRandomAccessBoundary = offset;
            randomAccessNeedsPreviousPes = true;
            previousPesSequenceForRandomAccess = m_lastVideoPesStartSequence;
          } else {
            // The prefix has already aged out.  Fall back to the RAI packet;
            // this case is only possible after severe reader lag.
            firstRandomAccessBoundary = offset;
          }
        }
      }
    }

    size_t boundaries[5];
    size_t boundaryCount = 0;
    boundaries[boundaryCount++] = 0;
    if (firstPatOffset != static_cast<size_t>(-1) &&
        firstPatOffset > 0 && firstPatOffset < size) {
      boundaries[boundaryCount++] = firstPatOffset;
    }
    if (firstRandomAccessBoundary != static_cast<size_t>(-1) &&
        firstRandomAccessBoundary > 0 && firstRandomAccessBoundary < size) {
      boundaries[boundaryCount++] = firstRandomAccessBoundary;
    }
    if (latestVideoPesOffset != static_cast<size_t>(-1) &&
        latestVideoPesOffset > 0 && latestVideoPesOffset < size) {
      boundaries[boundaryCount++] = latestVideoPesOffset;
    }
    boundaries[boundaryCount++] = size;
    std::sort(boundaries, boundaries + boundaryCount);

    size_t uniqueCount = 0;
    for (size_t i = 0; i < boundaryCount; ++i) {
      if (uniqueCount == 0 || boundaries[i] != boundaries[uniqueCount - 1]) {
        boundaries[uniqueCount++] = boundaries[i];
      }
    }

    unsigned latestVideoPesSequence = 0;
    for (size_t i = 0; i + 1 < uniqueCount; ++i) {
      const size_t begin = boundaries[i];
      const size_t end = boundaries[i + 1];
      if (end <= begin) continue;
      const bool containsPat = firstPatOffset != static_cast<size_t>(-1) &&
        firstPatOffset >= begin && firstPatOffset < end;
      const bool containsRandomAccess = !randomAccessNeedsPreviousPes &&
        firstRandomAccessBoundary != static_cast<size_t>(-1) &&
        firstRandomAccessBoundary == begin;
      const unsigned sequence = pushFrameLocked(
        data + begin, end - begin, pts, containsPat, containsRandomAccess);
      if (latestVideoPesOffset != static_cast<size_t>(-1) &&
          latestVideoPesOffset == begin) {
        latestVideoPesSequence = sequence;
      }
    }

    if (randomAccessNeedsPreviousPes) {
      markFrameRandomAccessLocked(previousPesSequenceForRandomAccess);
    }
    if (latestVideoPesSequence) m_lastVideoPesStartSequence = latestVideoPesSequence;
  }

  unsigned pushFrameLocked(const unsigned char* data, size_t size, const timeval& pts,
                           bool containsPat, bool containsRandomAccess) {
    if (!size) return 0;
    std::shared_ptr<std::vector<unsigned char> > frameData = acquireBufferLocked();
    frameData->assign(data, data + size);

    GstFrame frame;
    frame.data = frameData;
    frame.pts = pts;
    frame.sequence = ++m_sequence;
    frame.containsPat = containsPat;
    frame.containsVideoRandomAccess = containsRandomAccess;
    const unsigned frameSequence = frame.sequence;
    m_bufferBytes += frame.size();
    ++m_pushedFrames;
    m_pushedBytes += frame.size();
    m_frames.push_back(std::move(frame));

    if (containsRandomAccess) setJoinPointLocked(frameSequence);
    return frameSequence;
  }

  std::mutex m_mutex;
  std::deque<GstFrame> m_frames;
  std::vector<unsigned char> m_pending;
  std::vector<std::shared_ptr<std::vector<unsigned char> > > m_recyclePool;
  std::vector<RtspWakeup> m_wakeups;
  timeval m_pendingPts = {0, 0};
  size_t m_bufferBytes = 0;
  bool m_enabled = false;
  unsigned m_sequence = 0;
  unsigned m_joinSequence = 0;
  unsigned m_lastVideoPesStartSequence = 0;
  unsigned m_joinRandomAccessSequence = 0;
  bool m_haveJoinPoint = false;
  bool m_loggedFirstJoin = false;
  uint16_t m_pmtPid = 0x1fff;
  uint16_t m_videoPid = 0x1fff;
  TsVideoCodec m_videoCodec = TsVideoCodec::Unknown;
  VideoPesNalScanner m_videoScanner;
  bool m_videoPesRaiSeen = false;

  bool m_statsDirty = false;
  bool m_statsLogged = false;
  uint64_t m_pushCalls = 0;
  uint64_t m_inputBytes = 0;
  uint64_t m_pushedFrames = 0;
  uint64_t m_pushedBytes = 0;
  uint64_t m_popCalls = 0;
  uint64_t m_popHits = 0;
  uint64_t m_popMisses = 0;
  uint64_t m_popBytes = 0;
  uint64_t m_skippedFrames = 0;
  uint64_t m_evictedFrames = 0;
  uint64_t m_recycledBuffers = 0;
  uint64_t m_allocatedBuffers = 0;
  uint64_t m_syncLosses = 0;
  uint64_t m_droppedBytes = 0;
  size_t m_maxBufferBytes = 0;
  size_t m_maxFrames = 0;
  int64_t m_pushMaxUs = 0;
  int64_t m_pushLockWaitMaxUs = 0;
  int64_t m_popMaxUs = 0;
  int64_t m_popLockWaitMaxUs = 0;
  uint64_t m_wakeEventsTriggered = 0;
  uint64_t m_wakeEventsCoalesced = 0;
  size_t m_maxWakeObservers = 0;
  uint64_t m_nalAccessPoints = 0;
  uint64_t m_accessWithoutRai = 0;
};

class GstPipelineSource {
public:
  explicit GstPipelineSource(GstTsBuffer& buffer, HlsSegmentBuffer& hlsSegments)
    : m_buffer(buffer), m_hlsSegments(hlsSegments) {
  }

  ~GstPipelineSource() {
    stop();
  }

  bool start(const std::string& pipelineDescription, const Settings& settings, bool enableRtspBuffer) {
    stop();
    m_buffer.setEnabled(enableRtspBuffer);
    m_rtspPathActive.store(enableRtspBuffer, std::memory_order_relaxed);
    m_rtspPathEverActive.store(enableRtspBuffer, std::memory_order_relaxed);
    m_rtspIntegrityResetPending.store(false, std::memory_order_relaxed);
    m_lastError.clear();
    m_loggedFirstSample = false;
    m_sampleCount = 0;
    m_byteCount = 0;
    m_lastStatsLog = 0;
    m_lastHlsSlowLog = 0;
    m_lastDispatchSlowLog = 0;
    m_maxHlsPushUs = 0;
    m_hlsPushOver5ms = 0;
    m_hlsPushOver20ms = 0;
    m_maxRtspPushUs = 0;
    m_rtspPushOver5ms = 0;
    m_rtspPushOver20ms = 0;
    m_maxIntegrityCheckUs = 0;
    m_integrityCheckOver5ms = 0;
    m_maxDispatchUs = 0;
    m_dispatchOver10ms = 0;
    m_dispatchOver20ms = 0;
    m_tsIntegrity.reset();
    m_lastSampleArrivalUs = 0;
    m_maxSampleGapUs = 0;
    m_sampleGapOver1500ms = 0;
    m_sampleGapOver2500ms = 0;
    m_haveTimestampBase = false;
    m_timestampBase = GST_CLOCK_TIME_NONE;
    m_wallBaseUs = 0;
    m_muxAudioValveOpen = false;
    m_videoPtsOffset = videoPtsOffsetForSettings(settings);
    m_timestampFixCount = 0;
    m_loggedTimestampFix = false;
    if (m_videoPtsOffset) {
      daemonLog(LOG_INFO, "Applying video PTS offset before TS mux: %" G_GUINT64_FORMAT " ns", m_videoPtsOffset);
    }
    if (pipelineDescription.empty()) {
      m_lastError = "No supported Enigma2 Live555 GStreamer source backend available";
      daemonLog(LOG_WARNING, "%s", m_lastError.c_str());
      m_buffer.setEnabled(false);
      return false;
    }
    daemonLog(LOG_INFO, "Starting GStreamer source pipeline: %s", pipelineDescription.c_str());
    m_buffer.clear();
    GError* error = NULL;
    m_pipeline = gst_parse_launch(pipelineDescription.c_str(), &error);
    if (!m_pipeline) {
      if (error) {
        m_lastError = std::string("GStreamer pipeline parse failed: ") + error->message;
        daemonLog(LOG_WARNING, "%s", m_lastError.c_str());
        g_error_free(error);
      } else {
        m_lastError = "GStreamer pipeline parse failed";
        daemonLog(LOG_WARNING, "%s", m_lastError.c_str());
      }
      m_buffer.setEnabled(false);
      return false;
    }

    GstBus* bus = gst_element_get_bus(m_pipeline);
    if (bus) {
      gst_bus_set_sync_handler(bus, onBusMessage, this, NULL);
      gst_object_unref(bus);
    }

    applySettings(settings);

    GstElement* videoGate = gst_bin_get_by_name(GST_BIN(m_pipeline), "mux_video_gate");
    if (videoGate) {
      g_signal_connect(videoGate, "handoff", G_CALLBACK(onMuxVideoHandoff), this);
      GstPad* srcPad = gst_element_get_static_pad(videoGate, "src");
      if (srcPad) {
        gst_pad_add_probe(srcPad, GST_PAD_PROBE_TYPE_BUFFER, onMuxVideoPadBuffer, this, NULL);
        gst_object_unref(srcPad);
      }
      gst_object_unref(videoGate);
      daemonLog(LOG_INFO, "Installed RTSP mux video-first gate");
    }

    GstElement* sink = gst_bin_get_by_name(GST_BIN(m_pipeline), "rtsp_sink");
    if (!sink) {
      m_lastError = "GStreamer pipeline needs appsink name=rtsp_sink";
      daemonLog(LOG_WARNING, "%s", m_lastError.c_str());
      gst_object_unref(m_pipeline);
      m_pipeline = NULL;
      m_buffer.setEnabled(false);
      return false;
    }

    g_object_set(sink,
      "emit-signals", TRUE,
      "sync", FALSE,
      "max-buffers", RTSP_APPSINK_MAX_BUFFERS,
      "drop", FALSE,
      NULL);
    g_signal_connect(sink, "new-sample", G_CALLBACK(onNewSample), this);
    gst_object_unref(sink);

    GstStateChangeReturn state = gst_element_set_state(m_pipeline, GST_STATE_PLAYING);
    if (state == GST_STATE_CHANGE_FAILURE) {
      m_lastError = "GStreamer pipeline failed to enter PLAYING state";
      daemonLog(LOG_WARNING, "%s", m_lastError.c_str());
      stop();
      return false;
    }
    daemonLog(LOG_INFO, "GStreamer source pipeline set to PLAYING state result=%d", state);
    return true;
  }

  const std::string& lastError() const {
    return m_lastError;
  }

  void setRtspBufferEnabled(bool enabled) {
    if (enabled) {
      m_buffer.setEnabled(true);
      m_rtspPathEverActive.store(true, std::memory_order_relaxed);
      // The stream advanced while the RTSP path was disabled.  Reset the
      // continuity/PCR baseline in the appsink thread before inspecting the
      // first newly-enabled block, otherwise the intentional gap would be
      // reported as packet loss.
      m_rtspIntegrityResetPending.store(true, std::memory_order_relaxed);
      m_rtspPathActive.store(true, std::memory_order_release);
    } else {
      m_rtspPathActive.store(false, std::memory_order_release);
      m_buffer.setEnabled(false);
    }
  }

  void applySettings(const Settings& settings) {
    if (!m_pipeline) return;

    GstElement* asrc = getElementByName(m_pipeline, "dreamaudiosource0", "asrc");
    if (asrc) {
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(asrc), "bitrate")) {
        g_object_set(asrc, "bitrate", settings.audioBitrate, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(asrc), "input-mode")) {
        g_object_set(asrc, "input-mode", settings.inputMode, NULL);
      }
      gst_object_unref(asrc);
    }

    GstElement* vsrc = getElementByName(m_pipeline, "dreamvideosource0", "vsrc");
    if (vsrc) {
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "bitrate")) {
        g_object_set(vsrc, "bitrate", settings.videoBitrate, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "input-mode")) {
        g_object_set(vsrc, "input-mode", settings.inputMode, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "gop-length")) {
        g_object_set(vsrc, "gop-length", settings.gopLength, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "gop-scene")) {
        g_object_set(vsrc, "gop-scene", settings.gopOnSceneChange ? TRUE : FALSE, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "open-gop")) {
        g_object_set(vsrc, "open-gop", settings.openGOP ? TRUE : FALSE, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "bframes")) {
        g_object_set(vsrc, "bframes", settings.bFrames, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "pframes")) {
        g_object_set(vsrc, "pframes", settings.pFrames, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "slices")) {
        g_object_set(vsrc, "slices", settings.slices, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "level")) {
        g_object_set(vsrc, "level", settings.level, NULL);
      }
      if (g_object_class_find_property(G_OBJECT_GET_CLASS(vsrc), "caps")) {
        DreamVideoCaps videoCaps = normalizedDreamVideoCaps(settings);
        GstCaps* caps = gst_caps_new_simple("video/x-h264",
          "width", G_TYPE_INT, videoCaps.width,
          "height", G_TYPE_INT, videoCaps.height,
          "framerate", GST_TYPE_FRACTION, videoCaps.framerate.numerator, videoCaps.framerate.denominator,
          "profile", G_TYPE_STRING, h264ProfileName(settings),
          "stream-format", G_TYPE_STRING, "byte-stream",
          "alignment", G_TYPE_STRING, "au",
          NULL);
        g_object_set(vsrc, "caps", caps, NULL);
        gst_caps_unref(caps);
      }
      gst_object_unref(vsrc);
    }
  }

  void stop() {
    if (m_pipeline) {
      GstBus* bus = gst_element_get_bus(m_pipeline);
      if (bus) {
        gst_bus_set_sync_handler(bus, NULL, NULL, NULL);
        gst_object_unref(bus);
      }
      gst_element_set_state(m_pipeline, GST_STATE_NULL);
      gst_object_unref(m_pipeline);
      m_pipeline = NULL;
      daemonLog(LOG_INFO,
        "Stopped GStreamer source pipeline samples=%llu bytes=%llu rtspPushMax=%.3fms rtspOver5ms=%llu rtspOver20ms=%llu hlsPushMax=%.3fms hlsOver5ms=%llu hlsOver20ms=%llu integrityMax=%.3fms integrityOver5ms=%llu dispatchMax=%.3fms dispatchOver10ms=%llu dispatchOver20ms=%llu sampleGapMax=%.3fms gapOver1500ms=%llu gapOver2500ms=%llu",
        static_cast<unsigned long long>(m_sampleCount),
        static_cast<unsigned long long>(m_byteCount),
        static_cast<double>(m_maxRtspPushUs) / 1000.0,
        static_cast<unsigned long long>(m_rtspPushOver5ms),
        static_cast<unsigned long long>(m_rtspPushOver20ms),
        static_cast<double>(m_maxHlsPushUs) / 1000.0,
        static_cast<unsigned long long>(m_hlsPushOver5ms),
        static_cast<unsigned long long>(m_hlsPushOver20ms),
        static_cast<double>(m_maxIntegrityCheckUs) / 1000.0,
        static_cast<unsigned long long>(m_integrityCheckOver5ms),
        static_cast<double>(m_maxDispatchUs) / 1000.0,
        static_cast<unsigned long long>(m_dispatchOver10ms),
        static_cast<unsigned long long>(m_dispatchOver20ms),
        static_cast<double>(m_maxSampleGapUs) / 1000.0,
        static_cast<unsigned long long>(m_sampleGapOver1500ms),
        static_cast<unsigned long long>(m_sampleGapOver2500ms));
      if (m_rtspPathEverActive.load(std::memory_order_relaxed)) {
        m_buffer.logStats("source-stop");
        m_tsIntegrity.logStats("source-stop");
      }
    }
    m_rtspPathActive.store(false, std::memory_order_relaxed);
    m_buffer.setEnabled(false);
  }

private:
  static GstBusSyncReply onBusMessage(GstBus* /*bus*/, GstMessage* message, gpointer userData) {
    GstPipelineSource* self = static_cast<GstPipelineSource*>(userData);
    if (!self || !message) return GST_BUS_PASS;

    switch (GST_MESSAGE_TYPE(message)) {
      case GST_MESSAGE_ERROR: {
        GError* error = NULL;
        gchar* debug = NULL;
        gst_message_parse_error(message, &error, &debug);
        daemonLog(LOG_WARNING, "GStreamer error from %s: %s%s%s",
          GST_OBJECT_NAME(GST_MESSAGE_SRC(message)),
          error ? error->message : "unknown",
          debug ? " debug=" : "",
          debug ? debug : "");
        if (error) g_error_free(error);
        if (debug) g_free(debug);
        break;
      }
      case GST_MESSAGE_WARNING: {
        GError* error = NULL;
        gchar* debug = NULL;
        gst_message_parse_warning(message, &error, &debug);
        daemonLog(LOG_WARNING, "GStreamer warning from %s: %s%s%s",
          GST_OBJECT_NAME(GST_MESSAGE_SRC(message)),
          error ? error->message : "unknown",
          debug ? " debug=" : "",
          debug ? debug : "");
        if (error) g_error_free(error);
        if (debug) g_free(debug);
        break;
      }
      case GST_MESSAGE_EOS:
        daemonLog(LOG_WARNING, "GStreamer pipeline received EOS");
        break;
      case GST_MESSAGE_STATE_CHANGED:
        if (GST_MESSAGE_SRC(message) == GST_OBJECT(self->m_pipeline)) {
          GstState oldState, newState, pendingState;
          gst_message_parse_state_changed(message, &oldState, &newState, &pendingState);
          daemonLog(LOG_INFO, "GStreamer pipeline state %s -> %s pending=%s",
            gst_element_state_get_name(oldState),
            gst_element_state_get_name(newState),
            gst_element_state_get_name(pendingState));
        }
        break;
      default:
        break;
    }
    return GST_BUS_PASS;
  }

  static GstFlowReturn onNewSample(GstAppSink* sink, gpointer userData) {
    GstPipelineSource* self = static_cast<GstPipelineSource*>(userData);
    GstSample* sample = gst_app_sink_pull_sample(sink);
    if (!sample) return GST_FLOW_OK;

    GstBuffer* buffer = gst_sample_get_buffer(sample);
    GstMapInfo map;
    if (buffer && gst_buffer_map(buffer, &map, GST_MAP_READ)) {
      timeval now;
      gettimeofday(&now, NULL);
      const int64_t arrivalUs = static_cast<int64_t>(now.tv_sec) * 1000000LL + now.tv_usec;
      if (self->m_lastSampleArrivalUs > 0 && arrivalUs >= self->m_lastSampleArrivalUs) {
        const int64_t sampleGapUs = arrivalUs - self->m_lastSampleArrivalUs;
        if (sampleGapUs > self->m_maxSampleGapUs) self->m_maxSampleGapUs = sampleGapUs;
        if (sampleGapUs >= 1500000LL) ++self->m_sampleGapOver1500ms;
        if (sampleGapUs >= 2500000LL) ++self->m_sampleGapOver2500ms;
      }
      self->m_lastSampleArrivalUs = arrivalUs;
      timeval pts = self->samplePresentationTime(buffer, now);

      timeval dispatchStart;
      timeval stepStart;
      timeval stepEnd;
      gettimeofday(&dispatchStart, NULL);

      int64_t rtspPushUs = 0;
      int64_t integrityCheckUs = 0;
      const bool rtspPathActive =
        self->m_rtspPathActive.load(std::memory_order_acquire);
      if (rtspPathActive) {
        if (self->m_rtspIntegrityResetPending.exchange(false, std::memory_order_acq_rel)) {
          self->m_tsIntegrity.reset();
        }
        gettimeofday(&stepStart, NULL);
        self->m_buffer.push(map.data, map.size, pts);
        gettimeofday(&stepEnd, NULL);
        rtspPushUs = timevalToUs(stepEnd) - timevalToUs(stepStart);
      }

      gettimeofday(&stepStart, NULL);
      self->m_hlsSegments.push(map.data, map.size, pts);
      gettimeofday(&stepEnd, NULL);
      const int64_t hlsPushUs = timevalToUs(stepEnd) - timevalToUs(stepStart);

      if (rtspPathActive) {
        gettimeofday(&stepStart, NULL);
        self->m_tsIntegrity.push(map.data, map.size);
        gettimeofday(&stepEnd, NULL);
        integrityCheckUs = timevalToUs(stepEnd) - timevalToUs(stepStart);
      }
      const int64_t dispatchUs = timevalToUs(stepEnd) - timevalToUs(dispatchStart);

      self->m_sampleCount++;
      self->m_byteCount += map.size;
      if (rtspPushUs > self->m_maxRtspPushUs) self->m_maxRtspPushUs = rtspPushUs;
      if (rtspPushUs >= 5000LL) ++self->m_rtspPushOver5ms;
      if (rtspPushUs >= 20000LL) ++self->m_rtspPushOver20ms;
      if (hlsPushUs > self->m_maxHlsPushUs) self->m_maxHlsPushUs = hlsPushUs;
      if (hlsPushUs >= 5000LL) ++self->m_hlsPushOver5ms;
      if (hlsPushUs >= 20000LL) ++self->m_hlsPushOver20ms;
      if (integrityCheckUs > self->m_maxIntegrityCheckUs) self->m_maxIntegrityCheckUs = integrityCheckUs;
      if (integrityCheckUs >= 5000LL) ++self->m_integrityCheckOver5ms;
      if (dispatchUs > self->m_maxDispatchUs) self->m_maxDispatchUs = dispatchUs;
      if (dispatchUs >= 10000LL) ++self->m_dispatchOver10ms;
      if (dispatchUs >= 20000LL) ++self->m_dispatchOver20ms;
      time_t logNow = std::time(NULL);
      if (hlsPushUs >= HLS_PUSH_SLOW_MS * 1000LL &&
          (self->m_lastHlsSlowLog == 0 || logNow >= self->m_lastHlsSlowLog + GST_STATS_LOG_INTERVAL_SECONDS)) {
        self->m_lastHlsSlowLog = logNow;
        daemonLog(LOG_WARNING, "HLS segmenter push slow elapsed=%ldms sample=%u",
          static_cast<long>(hlsPushUs / 1000LL), static_cast<unsigned>(map.size));
      }
      if (dispatchUs >= HLS_PUSH_SLOW_MS * 1000LL &&
          (self->m_lastDispatchSlowLog == 0 || logNow >= self->m_lastDispatchSlowLog + GST_STATS_LOG_INTERVAL_SECONDS)) {
        self->m_lastDispatchSlowLog = logNow;
        daemonLog(LOG_WARNING,
          "Streaming dispatch slow total=%ldms rtsp=%ldms hls=%ldms integrity=%ldms sample=%u",
          static_cast<long>(dispatchUs / 1000LL),
          static_cast<long>(rtspPushUs / 1000LL),
          static_cast<long>(hlsPushUs / 1000LL),
          static_cast<long>(integrityCheckUs / 1000LL),
          static_cast<unsigned>(map.size));
      }
      if (!self->m_loggedFirstSample) {
        self->m_loggedFirstSample = true;
        self->m_lastStatsLog = logNow;
        daemonLog(LOG_INFO, "Received first GStreamer sample: %u bytes", static_cast<unsigned>(map.size));
      } else if (HLS_APPSINK_STATS_LOG_INTERVAL_SECONDS > 0 &&
                 logNow >= self->m_lastStatsLog + HLS_APPSINK_STATS_LOG_INTERVAL_SECONDS) {
        self->m_lastStatsLog = logNow;
        daemonLog(LOG_INFO, "GStreamer samples=%llu bytes=%llu last=%u",
          static_cast<unsigned long long>(self->m_sampleCount),
          static_cast<unsigned long long>(self->m_byteCount),
          static_cast<unsigned>(map.size));
      }
      gst_buffer_unmap(buffer, &map);
    }
    gst_sample_unref(sample);
    return GST_FLOW_OK;
  }

  static void onMuxVideoHandoff(GstElement* /*identity*/, GstBuffer* /*buffer*/, gpointer userData) {
    GstPipelineSource* self = static_cast<GstPipelineSource*>(userData);
    if (self) self->openMuxAudioValve();
  }

  static GstPadProbeReturn onMuxVideoPadBuffer(GstPad* /*pad*/, GstPadProbeInfo* info, gpointer userData) {
    GstPipelineSource* self = static_cast<GstPipelineSource*>(userData);
    if (!self || !info || !(GST_PAD_PROBE_INFO_TYPE(info) & GST_PAD_PROBE_TYPE_BUFFER)) return GST_PAD_PROBE_OK;
    GstBuffer* buffer = GST_PAD_PROBE_INFO_BUFFER(info);
    if (!buffer) return GST_PAD_PROBE_OK;

    GstBuffer* writable = gst_buffer_make_writable(buffer);
    if (!writable) return GST_PAD_PROBE_OK;
    if (writable != buffer) {
      GST_PAD_PROBE_INFO_DATA(info) = writable;
    }
    self->fixMuxVideoTimestamps(writable);
    return GST_PAD_PROBE_OK;
  }

  timeval samplePresentationTime(GstBuffer* buffer, const timeval& now) {
    GstClockTime timestamp = GST_BUFFER_PTS(buffer);
    if (!GST_CLOCK_TIME_IS_VALID(timestamp)) {
      timestamp = GST_BUFFER_DTS(buffer);
    }
    if (!GST_CLOCK_TIME_IS_VALID(timestamp)) {
      return now;
    }

    if (!m_haveTimestampBase) {
      m_haveTimestampBase = true;
      m_timestampBase = timestamp;
      m_wallBaseUs = timevalToUs(now);
      daemonLog(LOG_INFO, "Using GStreamer buffer timestamps for source block timing");
    }
    int64_t deltaUs = timestamp >= m_timestampBase
      ? static_cast<int64_t>((timestamp - m_timestampBase) / GST_USECOND)
      : -static_cast<int64_t>((m_timestampBase - timestamp) / GST_USECOND);
    return usToTimeval(m_wallBaseUs + deltaUs);
  }

  static GstClockTime videoPtsOffsetForSettings(const Settings& settings) {
    const char* configured = std::getenv(VIDEO_PTS_OFFSET_ENV);
    if (configured && *configured) {
      char* end = NULL;
      long ms = std::strtol(configured, &end, 10);
      if (end && !*end && ms >= 0) {
        return static_cast<GstClockTime>(ms) * GST_MSECOND;
      }
      daemonLog(LOG_WARNING, "Ignoring invalid %s='%s'", VIDEO_PTS_OFFSET_ENV, configured);
    }
    if (settings.bFrames <= 0) return 0;
    GstFraction framerate = normalizedDreamFramerate(settings);
    if (framerate.numerator <= 0 || framerate.denominator <= 0) return 0;
    return gst_util_uint64_scale(GST_SECOND, framerate.denominator, framerate.numerator);
  }

  void fixMuxVideoTimestamps(GstBuffer* buffer) {
    if (!buffer) return;
    if (m_videoPtsOffset && GST_CLOCK_TIME_IS_VALID(GST_BUFFER_PTS(buffer))) {
      GST_BUFFER_PTS(buffer) += m_videoPtsOffset;
    }
    if (GST_CLOCK_TIME_IS_VALID(GST_BUFFER_DTS(buffer)) &&
        GST_CLOCK_TIME_IS_VALID(GST_BUFFER_PTS(buffer)) &&
        GST_BUFFER_PTS(buffer) < GST_BUFFER_DTS(buffer)) {
      GstClockTimeDiff delta = static_cast<GstClockTimeDiff>(GST_BUFFER_DTS(buffer) - GST_BUFFER_PTS(buffer));
      GST_BUFFER_PTS(buffer) = GST_BUFFER_DTS(buffer);
      ++m_timestampFixCount;
      if (!m_loggedTimestampFix || (m_timestampFixCount % 1000) == 0) {
        m_loggedTimestampFix = true;
        daemonLog(LOG_WARNING, "Corrected video PTS before TS mux count=%llu last_delta=%" G_GINT64_FORMAT " ns",
          static_cast<unsigned long long>(m_timestampFixCount), static_cast<gint64>(delta));
      }
    }
  }

  void openMuxAudioValve() {
    if (m_muxAudioValveOpen || !m_pipeline) return;
    GstElement* valve = gst_bin_get_by_name(GST_BIN(m_pipeline), "mux_audio_valve");
    if (!valve) {
      m_muxAudioValveOpen = true;
      return;
    }
    g_object_set(valve, "drop", FALSE, NULL);
    gst_object_unref(valve);
    m_muxAudioValveOpen = true;
    daemonLog(LOG_INFO, "Opened RTSP mux audio gate after first video buffer");
  }

  GstTsBuffer& m_buffer;
  HlsSegmentBuffer& m_hlsSegments;
  GstElement* m_pipeline = NULL;
  std::string m_lastError;
  bool m_loggedFirstSample = false;
  bool m_haveTimestampBase = false;
  GstClockTime m_timestampBase = GST_CLOCK_TIME_NONE;
  int64_t m_wallBaseUs = 0;
  bool m_muxAudioValveOpen = false;
  GstClockTime m_videoPtsOffset = 0;
  uint64_t m_timestampFixCount = 0;
  bool m_loggedTimestampFix = false;
  uint64_t m_sampleCount = 0;
  uint64_t m_byteCount = 0;
  time_t m_lastStatsLog = 0;
  time_t m_lastHlsSlowLog = 0;
  time_t m_lastDispatchSlowLog = 0;
  int64_t m_maxHlsPushUs = 0;
  uint64_t m_hlsPushOver5ms = 0;
  uint64_t m_hlsPushOver20ms = 0;
  int64_t m_maxRtspPushUs = 0;
  uint64_t m_rtspPushOver5ms = 0;
  uint64_t m_rtspPushOver20ms = 0;
  int64_t m_maxIntegrityCheckUs = 0;
  uint64_t m_integrityCheckOver5ms = 0;
  int64_t m_maxDispatchUs = 0;
  uint64_t m_dispatchOver10ms = 0;
  uint64_t m_dispatchOver20ms = 0;
  MpegTsIntegrityMonitor m_tsIntegrity;
  std::atomic<bool> m_rtspPathActive{false};
  std::atomic<bool> m_rtspPathEverActive{false};
  std::atomic<bool> m_rtspIntegrityResetPending{false};
  int64_t m_lastSampleArrivalUs = 0;
  int64_t m_maxSampleGapUs = 0;
  uint64_t m_sampleGapOver1500ms = 0;
  uint64_t m_sampleGapOver2500ms = 0;
};

class GstTsFramedSource : public FramedSource {
public:
  static GstTsFramedSource* createNew(UsageEnvironment& env, GstTsBuffer& buffer,
                                      bool usePcrFramer, unsigned clientSessionId) {
    return new GstTsFramedSource(env, buffer, usePcrFramer, clientSessionId);
  }

private:
  GstTsFramedSource(UsageEnvironment& env, GstTsBuffer& buffer,
                    bool usePcrFramer, unsigned clientSessionId)
    : FramedSource(env), m_buffer(buffer), m_usePcrFramer(usePcrFramer),
      m_clientSessionId(clientSessionId),
      m_mode(usePcrFramer ? "live555-pcr" : "direct-estimated") {
    m_sequence = m_buffer.joinSequence();
    m_joinRandomAccessSequence = m_buffer.joinRandomAccessSequence();
    m_jumpToRandomAccess = m_joinRandomAccessSequence > m_sequence + 1;
    m_waitForJoinPoint = !m_buffer.haveJoinPoint();

    m_eventTriggerId = envir().taskScheduler().createEventTrigger(onBufferEvent);
    if (m_eventTriggerId != 0) {
      m_eventDriven = true;
      m_buffer.registerWakeup(&envir().taskScheduler(), m_eventTriggerId, this);
    } else {
      m_useFallbackPolling = true;
      daemonLog(LOG_WARNING,
        "RTSP source session=%u could not allocate LIVE555 event trigger; using %lld us polling",
        m_clientSessionId, static_cast<long long>(RTSP_FALLBACK_POLL_US));
    }

    daemonLog(LOG_INFO,
      "RTSP source session=%u join=%u ra=%u latest=%u haveJoin=%d mode=%s eventDriven=%d zeroCopyRead=1 hotPathInfoLogs=0",
      m_clientSessionId, m_sequence, m_joinRandomAccessSequence, m_buffer.latestSequence(),
      m_waitForJoinPoint ? 0 : 1, m_mode.c_str(), m_eventDriven ? 1 : 0);
  }

  virtual ~GstTsFramedSource() {
    if (nextTask() != NULL) {
      envir().taskScheduler().unscheduleDelayedTask(nextTask());
    }
    if (m_eventFinishTask != NULL) {
      envir().taskScheduler().unscheduleDelayedTask(m_eventFinishTask);
    }
    if (m_eventTriggerId != 0) {
      m_buffer.unregisterWakeup(m_eventTriggerId, this);
      envir().taskScheduler().deleteEventTrigger(m_eventTriggerId);
      m_eventTriggerId = 0;
    }
    m_frame.data.reset();
    finishJoinWait();
    finishDataWait();
    logStats("destroy");
  }

  virtual void doGetNextFrame() {
    deliverFrame();
  }

  virtual void doStopGettingFrames() {
    if (nextTask() != NULL) {
      envir().taskScheduler().unscheduleDelayedTask(nextTask());
    }
  }

  static void onBufferEvent(void* clientData) {
    GstTsFramedSource* self = static_cast<GstTsFramedSource*>(clientData);
    if (!self) return;
    ++self->m_eventCallbacks;
    // Keep the trigger marked pending until this handler has returned. LIVE555
    // requires that an event ID is not triggered again while its handler runs.
    if (self->m_eventFinishTask == NULL) {
      self->m_eventFinishTask = self->envir().taskScheduler().scheduleDelayedTask(
        0, finishBufferEvent, self);
    }
    if (self->nextTask() == NULL) self->deliverFrame();
  }

  static void finishBufferEvent(void* clientData) {
    GstTsFramedSource* self = static_cast<GstTsFramedSource*>(clientData);
    if (!self) return;
    self->m_eventFinishTask = NULL;
    const bool coalesced = self->m_buffer.wakeupHandled(self->m_eventTriggerId, self);
    if (coalesced && self->isCurrentlyAwaitingData() && self->nextTask() == NULL) {
      self->deliverFrame();
    }
  }

  static void retry(void* clientData) {
    GstTsFramedSource* self = static_cast<GstTsFramedSource*>(clientData);
    if (!self) return;
    self->nextTask() = NULL;
    if (self->m_useFallbackPolling) ++self->m_fallbackPolls;
    else ++self->m_scheduledRetries;
    self->deliverFrame();
  }

  void scheduleFallback(int64_t delayUs = RTSP_FALLBACK_POLL_US) {
    if (nextTask() != NULL) return;
    nextTask() = envir().taskScheduler().scheduleDelayedTask(delayUs, retry, this);
  }

  void markJoinWait() {
    if (m_waitingForJoin) return;
    timeval now;
    gettimeofday(&now, NULL);
    m_waitingForJoin = true;
    m_joinWaitStartUs = timevalToUs(now);
  }

  void finishJoinWait() {
    if (!m_waitingForJoin) return;
    timeval now;
    gettimeofday(&now, NULL);
    m_joinWaitUs += std::max<int64_t>(0, timevalToUs(now) - m_joinWaitStartUs);
    m_waitingForJoin = false;
    m_joinWaitStartUs = 0;
  }

  void markDataWait() {
    if (m_waitingForData) return;
    timeval now;
    gettimeofday(&now, NULL);
    m_waitingForData = true;
    m_waitStartUs = timevalToUs(now);
    ++m_waitEvents;
  }

  void finishDataWait() {
    if (!m_waitingForData) return;
    timeval now;
    gettimeofday(&now, NULL);
    const int64_t elapsed = std::max<int64_t>(0, timevalToUs(now) - m_waitStartUs);
    if (elapsed > m_waitMaxUs) m_waitMaxUs = elapsed;
    if (elapsed >= 20000LL) ++m_waitOver20ms;
    if (elapsed >= 100000LL) ++m_waitOver100ms;
    if (elapsed >= 500000LL) ++m_waitOver500ms;
    m_waitingForData = false;
    m_waitStartUs = 0;
  }

  void updateDirectRateEstimate(const GstFrame& frame) {
    if (m_usePcrFramer) return;
    const int64_t framePtsUs = timevalToUs(frame.pts);
    if (!m_haveRateTimestamp) {
      m_haveRateTimestamp = true;
      m_lastRatePtsUs = framePtsUs;
      m_bytesSinceRateTimestamp = 0;
      return;
    }
    if (framePtsUs <= m_lastRatePtsUs || m_bytesSinceRateTimestamp == 0) return;

    const int64_t deltaUs = framePtsUs - m_lastRatePtsUs;
    const double candidate = static_cast<double>(deltaUs) /
      static_cast<double>(m_bytesSinceRateTimestamp);
    // Accept approximately 8 kbit/s through 160 Mbit/s.  This wide range
    // rejects timestamp resets without constraining normal VBR transport data.
    if (candidate >= 0.05 && candidate <= 1000.0) {
      if (!m_haveDirectRateEstimate) {
        m_directUsPerByte = candidate;
        m_haveDirectRateEstimate = true;
      } else {
        m_directUsPerByte = m_directUsPerByte * 0.75 + candidate * 0.25;
      }
      ++m_directRateUpdates;
    } else {
      ++m_directRateRejected;
    }
    m_lastRatePtsUs = framePtsUs;
    m_bytesSinceRateTimestamp = 0;
  }

  unsigned directDurationForBytes(unsigned bytes) const {
    double duration = static_cast<double>(bytes) * m_directUsPerByte;
    if (duration < 1.0) duration = 1.0;
    if (duration > 100000.0) duration = 100000.0;
    return static_cast<unsigned>(duration + 0.5);
  }

  void setWallclockPresentationTime() {
    timeval now;
    gettimeofday(&now, NULL);
    int64_t presentationUs = timevalToUs(now);
    if (m_lastPresentationUs > 0 && presentationUs <= m_lastPresentationUs) {
      presentationUs = m_lastPresentationUs + 1;
      ++m_timestampClamps;
    }
    m_lastPresentationUs = presentationUs;
    fPresentationTime = usToTimeval(presentationUs);

    if (m_lastDeliveryWallUs > 0 && presentationUs >= m_lastDeliveryWallUs) {
      const int64_t gapUs = presentationUs - m_lastDeliveryWallUs;
      if (gapUs > m_deliveryGapMaxUs) m_deliveryGapMaxUs = gapUs;
      if (gapUs >= 20000LL) ++m_deliveryGapOver20ms;
      if (gapUs >= 100000LL) ++m_deliveryGapOver100ms;
      if (gapUs >= 500000LL) ++m_deliveryGapOver500ms;
    }
    m_lastDeliveryWallUs = presentationUs;
  }

  void deliverFrame() {
    if (!isCurrentlyAwaitingData()) return;

    if (m_waitForJoinPoint) {
      if (!m_buffer.haveJoinPoint()) {
        markJoinWait();
        if (m_useFallbackPolling) scheduleFallback();
        return;
      }
      finishJoinWait();
      m_sequence = m_buffer.joinSequence();
      m_joinRandomAccessSequence = m_buffer.joinRandomAccessSequence();
      m_jumpToRandomAccess = m_joinRandomAccessSequence > m_sequence + 1;
      m_waitForJoinPoint = false;
      daemonLog(LOG_INFO,
        "RTSP source session=%u locked join=%u ra=%u latest=%u boundary=pes+rai/hevc-irap",
        m_clientSessionId, m_sequence, m_joinRandomAccessSequence, m_buffer.latestSequence());
    }

    if (m_haveFrame && m_frameOffset >= m_frame.size()) {
      if (m_jumpToRandomAccess && !m_frame.containsVideoRandomAccess &&
          m_joinRandomAccessSequence > m_sequence + 1) {
        daemonLog(LOG_INFO,
          "RTSP source session=%u jumping PSI sequence=%u to video sequence=%u",
          m_clientSessionId, m_sequence, m_joinRandomAccessSequence);
        m_sequence = m_joinRandomAccessSequence - 1;
      }
      m_jumpToRandomAccess = false;
      m_haveFrame = false;
      m_frame.data.reset();
      m_frameOffset = 0;
    }

    if (!m_haveFrame) {
      unsigned skippedFrames = 0;
      if (!m_buffer.popAfter(m_sequence, m_frame, &skippedFrames)) {
        markDataWait();
        if (m_useFallbackPolling) scheduleFallback();
        return;
      }
      finishDataWait();
      updateDirectRateEstimate(m_frame);
      ++m_inputBlockCount;
      if (skippedFrames) {
        m_skippedFrames += skippedFrames;
        const unsigned joinSequence = m_buffer.joinSequence();
        const unsigned randomAccessSequence = m_buffer.joinRandomAccessSequence();
        const bool canResync = m_buffer.haveJoinPoint() &&
          randomAccessSequence > joinSequence && joinSequence != m_lastResyncJoinSequence;
        time_t now = std::time(NULL);
        if (now >= m_lastSkipLog + 5) {
          m_lastSkipLog = now;
          daemonLog(LOG_WARNING,
            "RTSP source session=%u skipped=%u totalSkipped=%llu sequence=%u resync=%d join=%u ra=%u",
            m_clientSessionId, skippedFrames,
            static_cast<unsigned long long>(m_skippedFrames), m_sequence,
            canResync ? 1 : 0, joinSequence, randomAccessSequence);
        }
        if (canResync) {
          m_lastResyncJoinSequence = joinSequence;
          ++m_resyncCount;
          m_frame.data.reset();
          m_haveFrame = false;
          m_frameOffset = 0;
          m_sequence = joinSequence;
          m_joinRandomAccessSequence = randomAccessSequence;
          m_jumpToRandomAccess = randomAccessSequence > joinSequence + 1;
          scheduleFallback(0);
          return;
        }
      }
      m_frameOffset = 0;
      m_haveFrame = static_cast<bool>(m_frame.data) && m_frame.size() >= TS_PACKET_SIZE;
      if (!m_haveFrame) {
        m_frame.data.reset();
        markDataWait();
        if (m_useFallbackPolling) scheduleFallback();
        return;
      }
    }

    const size_t remaining = m_frame.size() - m_frameOffset;
    size_t maxFrameSize = std::min<size_t>(fMaxSize, TS_RTP_CHUNK_SIZE);
    fFrameSize = static_cast<unsigned>(std::min<size_t>(remaining, maxFrameSize));
    if (fFrameSize >= TS_PACKET_SIZE) fFrameSize -= fFrameSize % TS_PACKET_SIZE;
    if (fFrameSize == 0) {
      if (remaining < TS_PACKET_SIZE) {
        m_frameOffset = m_frame.size();
      }
      scheduleFallback(1000);
      return;
    }

    fNumTruncatedBytes = 0;
    std::memcpy(fTo, m_frame.data->data() + m_frameOffset, fFrameSize);
    m_frameOffset += fFrameSize;
    setWallclockPresentationTime();
    fDurationInMicroseconds = m_usePcrFramer ? 0 : directDurationForBytes(fFrameSize);
    if (!m_usePcrFramer) m_bytesSinceRateTimestamp += fFrameSize;

    ++m_deliveryCount;
    m_deliveryBytes += fFrameSize;
    if (!m_loggedFirstDelivery) {
      m_loggedFirstDelivery = true;
      daemonLog(LOG_INFO,
        "RTSP source session=%u first delivery=%u sequence=%u pat=%d video_ra=%d max=%u remaining=%u mode=%s rtpTimestamp=wallclock eventDriven=%d",
        m_clientSessionId, fFrameSize, m_frame.sequence,
        m_frame.containsPat ? 1 : 0, m_frame.containsVideoRandomAccess ? 1 : 0,
        fMaxSize, static_cast<unsigned>(remaining), m_mode.c_str(),
        m_eventDriven ? 1 : 0);
    }
    FramedSource::afterGetting(this);
  }

  void logStats(const char* reason) const {
    daemonLog(LOG_INFO,
      "RTSP source stats reason=%s session=%u mode=%s deliveries=%llu bytes=%llu inputBlocks=%llu skipped=%llu resyncs=%llu joinWait=%.3fms waitEvents=%llu waitMax=%.3fms over20ms=%llu over100ms=%llu over500ms=%llu eventCallbacks=%llu fallbackPolls=%llu scheduledRetries=%llu deliveryGapMax=%.3fms gapOver20ms=%llu gapOver100ms=%llu gapOver500ms=%llu timestampClamps=%llu directRateUpdates=%llu directRateRejected=%llu directUsPerByte=%.6f zeroCopyRead=1 eventDriven=%d hotPathInfoLogs=0",
      reason ? reason : "unknown", m_clientSessionId, m_mode.c_str(),
      static_cast<unsigned long long>(m_deliveryCount),
      static_cast<unsigned long long>(m_deliveryBytes),
      static_cast<unsigned long long>(m_inputBlockCount),
      static_cast<unsigned long long>(m_skippedFrames),
      static_cast<unsigned long long>(m_resyncCount),
      static_cast<double>(m_joinWaitUs) / 1000.0,
      static_cast<unsigned long long>(m_waitEvents),
      static_cast<double>(m_waitMaxUs) / 1000.0,
      static_cast<unsigned long long>(m_waitOver20ms),
      static_cast<unsigned long long>(m_waitOver100ms),
      static_cast<unsigned long long>(m_waitOver500ms),
      static_cast<unsigned long long>(m_eventCallbacks),
      static_cast<unsigned long long>(m_fallbackPolls),
      static_cast<unsigned long long>(m_scheduledRetries),
      static_cast<double>(m_deliveryGapMaxUs) / 1000.0,
      static_cast<unsigned long long>(m_deliveryGapOver20ms),
      static_cast<unsigned long long>(m_deliveryGapOver100ms),
      static_cast<unsigned long long>(m_deliveryGapOver500ms),
      static_cast<unsigned long long>(m_timestampClamps),
      static_cast<unsigned long long>(m_directRateUpdates),
      static_cast<unsigned long long>(m_directRateRejected),
      m_directUsPerByte,
      m_eventDriven ? 1 : 0);
  }

  GstTsBuffer& m_buffer;
  const bool m_usePcrFramer;
  const unsigned m_clientSessionId;
  const std::string m_mode;
  EventTriggerId m_eventTriggerId = 0;
  TaskToken m_eventFinishTask = NULL;
  unsigned m_sequence = 0;
  unsigned m_joinRandomAccessSequence = 0;
  GstFrame m_frame;
  size_t m_frameOffset = 0;
  bool m_haveFrame = false;
  bool m_waitForJoinPoint = false;
  bool m_jumpToRandomAccess = false;
  bool m_loggedFirstDelivery = false;
  bool m_eventDriven = false;
  bool m_useFallbackPolling = false;
  bool m_waitingForJoin = false;
  int64_t m_joinWaitStartUs = 0;
  int64_t m_joinWaitUs = 0;
  bool m_waitingForData = false;
  int64_t m_waitStartUs = 0;
  uint64_t m_deliveryCount = 0;
  uint64_t m_deliveryBytes = 0;
  uint64_t m_inputBlockCount = 0;
  uint64_t m_skippedFrames = 0;
  uint64_t m_resyncCount = 0;
  unsigned m_lastResyncJoinSequence = 0;
  uint64_t m_waitEvents = 0;
  int64_t m_waitMaxUs = 0;
  uint64_t m_waitOver20ms = 0;
  uint64_t m_waitOver100ms = 0;
  uint64_t m_waitOver500ms = 0;
  uint64_t m_eventCallbacks = 0;
  uint64_t m_fallbackPolls = 0;
  uint64_t m_scheduledRetries = 0;
  int64_t m_lastPresentationUs = 0;
  int64_t m_lastDeliveryWallUs = 0;
  int64_t m_deliveryGapMaxUs = 0;
  uint64_t m_deliveryGapOver20ms = 0;
  uint64_t m_deliveryGapOver100ms = 0;
  uint64_t m_deliveryGapOver500ms = 0;
  uint64_t m_timestampClamps = 0;
  bool m_haveRateTimestamp = false;
  bool m_haveDirectRateEstimate = false;
  int64_t m_lastRatePtsUs = 0;
  uint64_t m_bytesSinceRateTimestamp = 0;
  double m_directUsPerByte = 4.0; // initial estimate: 2 Mbit/s transport rate
  uint64_t m_directRateUpdates = 0;
  uint64_t m_directRateRejected = 0;
  time_t m_lastSkipLog = 0;
};

class Enigma2MpegTsRTPSink : public SimpleRTPSink {
public:
  static Enigma2MpegTsRTPSink* createNew(UsageEnvironment& env, Groupsock* rtpGroupsock,
                                          unsigned sinkId) {
    return new Enigma2MpegTsRTPSink(env, rtpGroupsock, sinkId);
  }

protected:
  Enigma2MpegTsRTPSink(UsageEnvironment& env, Groupsock* rtpGroupsock, unsigned sinkId)
    : SimpleRTPSink(env, rtpGroupsock, 33, 90000, "video", "MP2T", 1, True, False),
      m_sinkId(sinkId) {
  }

  virtual ~Enigma2MpegTsRTPSink() {
    RTPTransmissionStatsDB& statsDb = transmissionStatsDB();
    RTPTransmissionStatsDB::Iterator iterator(statsDb);
    RTPTransmissionStats* stats = NULL;
    uint64_t totalLost = 0;
    double maxLossPercent = 0.0;
    double maxJitterMs = 0.0;
    double maxRttMs = 0.0;
    unsigned lastPacketReceived = 0;
    std::string receiver;
    while ((stats = iterator.next()) != NULL) {
      totalLost += stats->totNumPacketsLost();
      const double lossPercent = 100.0 * static_cast<double>(stats->packetLossRatio()) / 256.0;
      const double jitterMs = 1000.0 * static_cast<double>(stats->jitter()) / 90000.0;
      const double rttMs = 1000.0 * static_cast<double>(stats->roundTripDelay()) / 65536.0;
      if (lossPercent > maxLossPercent) maxLossPercent = lossPercent;
      if (jitterMs > maxJitterMs) maxJitterMs = jitterMs;
      if (rttMs > maxRttMs) maxRttMs = rttMs;
      if (stats->lastPacketNumReceived() >= lastPacketReceived) {
        lastPacketReceived = stats->lastPacketNumReceived();
        receiver = socketAddressName(stats->lastFromAddress());
      }
    }
    daemonLog(LOG_INFO,
      "RTSP RTP stats reason=sink-destroy sink=%u sentPackets=%u wireBytes=%u receivers=%u lostTotal=%llu lossMax=%.3f%% jitterMax=%.3fms rttMax=%.3fms lastPacketReceived=%u%s%s",
      m_sinkId, fPacketCount, fTotalOctetCount, statsDb.numReceivers(),
      static_cast<unsigned long long>(totalLost), maxLossPercent, maxJitterMs, maxRttMs,
      lastPacketReceived, receiver.empty() ? "" : " receiver=", receiver.empty() ? "" : receiver.c_str());
  }

private:
  const unsigned m_sinkId;
};

class Enigma2TsSubsession : public OnDemandServerMediaSubsession {
public:
  static Enigma2TsSubsession* createNew(UsageEnvironment& env, GstTsBuffer& buffer,
                                        RtspClientStartCallback startCallback,
                                        RtspClientStopCallback stopCallback,
                                        void* callbackData) {
    return new Enigma2TsSubsession(env, buffer, startCallback, stopCallback, callbackData);
  }

private:
  Enigma2TsSubsession(UsageEnvironment& env, GstTsBuffer& buffer,
                      RtspClientStartCallback startCallback,
                      RtspClientStopCallback stopCallback,
                      void* callbackData)
    : OnDemandServerMediaSubsession(env, False), m_buffer(buffer),
      m_startCallback(startCallback), m_stopCallback(stopCallback), m_callbackData(callbackData) {
  }

  virtual ~Enigma2TsSubsession() {
    if (m_rtpSinkCount || m_rtpSendErrors) {
      daemonLog(LOG_INFO, "RTSP RTP stats sinks=%llu sendErrors=%llu",
        static_cast<unsigned long long>(m_rtpSinkCount),
        static_cast<unsigned long long>(m_rtpSendErrors));
    }
  }

  virtual void getStreamParameters(unsigned clientSessionId,
                                   struct sockaddr_storage const& clientAddress,
                                   Port const& clientRTPPort,
                                   Port const& clientRTCPPort,
                                   int tcpSocketNum,
                                   unsigned char rtpChannelId,
                                   unsigned char rtcpChannelId,
                                   TLSState* tlsState,
                                   struct sockaddr_storage& destinationAddress,
                                   u_int8_t& destinationTTL,
                                   Boolean& isMulticast,
                                   Port& serverRTPPort,
                                   Port& serverRTCPPort,
                                   void*& streamToken) {
    if (clientSessionId != 0) {
      const std::string client = socketAddressName(clientAddress);
      const char* transport = tcpSocketNum >= 0 ? "tcp-interleaved" : "udp";
      m_sessionClients[clientSessionId] = client;
      m_sessionTransports[clientSessionId] = transport;
      daemonLog(LOG_INFO, "RTSP session %u setup client=%s transport=%s",
        clientSessionId, client.empty() ? "unknown" : client.c_str(), transport);
    }
    OnDemandServerMediaSubsession::getStreamParameters(clientSessionId, clientAddress,
      clientRTPPort, clientRTCPPort, tcpSocketNum, rtpChannelId, rtcpChannelId, tlsState,
      destinationAddress, destinationTTL, isMulticast, serverRTPPort, serverRTCPPort, streamToken);
  }

  virtual FramedSource* createNewStreamSource(unsigned clientSessionId, unsigned& estBitrate) {
    estBitrate = 5000;
    std::string client = clientForSession(clientSessionId);
    if (clientSessionId != 0 && m_startCallback && !m_startCallback(clientSessionId, client.c_str(), m_callbackData)) {
      m_sessionClients.erase(clientSessionId);
      m_sessionTransports.erase(clientSessionId);
      return NULL;
    }
    if (envEnabled(DIRECT_TS_RTP_ENV)) {
      FramedSource* source = GstTsFramedSource::createNew(envir(), m_buffer, false, clientSessionId);
      daemonLog(LOG_INFO,
        "RTSP session %u using direct MP2T RTP with estimated per-packet pacing", clientSessionId);
      return source;
    }
    FramedSource* source = GstTsFramedSource::createNew(envir(), m_buffer, true, clientSessionId);
    daemonLog(LOG_INFO,
      "RTSP session %u using Live555 MPEG2TransportStreamFramer PCR pacing", clientSessionId);
    return MPEG2TransportStreamFramer::createNew(envir(), source);
  }

  virtual void deleteStream(unsigned clientSessionId, void*& streamToken) {
    OnDemandServerMediaSubsession::deleteStream(clientSessionId, streamToken);
    if (clientSessionId != 0) {
      std::string transport = takeTransportForSession(clientSessionId);
      daemonLog(LOG_INFO, "RTSP session %u transport=%s closed", clientSessionId,
        transport.empty() ? "unknown" : transport.c_str());
      if (m_stopCallback) {
        std::string client = takeClientForSession(clientSessionId);
        m_stopCallback(clientSessionId, client.c_str(), m_callbackData);
      } else {
        takeClientForSession(clientSessionId);
      }
    }
  }

  virtual RTPSink* createNewRTPSink(Groupsock* rtpGroupsock,
                                    unsigned char /*rtpPayloadTypeIfDynamic*/,
                                    FramedSource* /*inputSource*/) {
    unsigned sendBuffer = 0;
    if (rtpGroupsock && rtpGroupsock->socketNum() >= 0) {
      sendBuffer = increaseSendBufferTo(envir(), rtpGroupsock->socketNum(),
        RTSP_UDP_SEND_BUFFER_BYTES);
    }
    const unsigned sinkId = static_cast<unsigned>(m_rtpSinkCount + 1);
    Enigma2MpegTsRTPSink* sink = Enigma2MpegTsRTPSink::createNew(
      envir(), rtpGroupsock, sinkId);
    if (!sink) return NULL;
    ++m_rtpSinkCount;
    sink->setOnSendErrorFunc(onRtpSendError, this);
    daemonLog(LOG_INFO,
      "RTSP RTP sink created sink=%u sourceChunk=%u udpSendBuffer=%u pacing=source-duration/PCR sendErrorLog=rate-limited rtcpStats=1",
      sinkId, static_cast<unsigned>(TS_RTP_CHUNK_SIZE), sendBuffer);
    return sink;
  }

  static void onRtpSendError(void* clientData) {
    Enigma2TsSubsession* self = static_cast<Enigma2TsSubsession*>(clientData);
    if (!self) return;
    ++self->m_rtpSendErrors;
    const time_t now = std::time(NULL);
    if (self->m_rtpSendErrors == 1 || now >= self->m_lastRtpSendErrorLog + 5) {
      self->m_lastRtpSendErrorLog = now;
      daemonLog(LOG_WARNING, "RTSP RTP send error total=%llu",
        static_cast<unsigned long long>(self->m_rtpSendErrors));
    }
  }

  GstTsBuffer& m_buffer;
  RtspClientStartCallback m_startCallback;
  RtspClientStopCallback m_stopCallback;
  void* m_callbackData;
  std::map<unsigned, std::string> m_sessionClients;
  std::map<unsigned, std::string> m_sessionTransports;
  uint64_t m_rtpSinkCount = 0;
  uint64_t m_rtpSendErrors = 0;
  time_t m_lastRtpSendErrorLog = 0;

  std::string clientForSession(unsigned clientSessionId) const {
    std::map<unsigned, std::string>::const_iterator it = m_sessionClients.find(clientSessionId);
    return it == m_sessionClients.end() ? "" : it->second;
  }

  std::string takeClientForSession(unsigned clientSessionId) {
    std::map<unsigned, std::string>::iterator it = m_sessionClients.find(clientSessionId);
    if (it == m_sessionClients.end()) return "";
    std::string client = it->second;
    m_sessionClients.erase(it);
    return client;
  }

  std::string takeTransportForSession(unsigned clientSessionId) {
    std::map<unsigned, std::string>::iterator it = m_sessionTransports.find(clientSessionId);
    if (it == m_sessionTransports.end()) return "";
    std::string transport = it->second;
    m_sessionTransports.erase(it);
    return transport;
  }
};

class Enigma2Live555App {
public:
  Enigma2Live555App()
    : m_gstSource(m_tsBuffer, m_hlsSegments) {
  }

  ~Enigma2Live555App() {
    stopDBus();
    if (m_controlApplyTask) {
      m_env->taskScheduler().unscheduleDelayedTask(m_controlApplyTask);
      m_controlApplyTask = NULL;
    }
    stopHlsServer();
    stopRtspServer();
    m_gstSource.stop();
    m_hlsSegments.stop();
    if (m_introspection) {
      g_dbus_node_info_unref(m_introspection);
      m_introspection = NULL;
    }
    if (m_env) {
      m_env->reclaim();
      m_env = NULL;
    }
    delete m_scheduler;
    m_scheduler = NULL;
  }

  bool init(int argc, char** argv) {
    gst_init(&argc, &argv);
    m_scheduler = BasicTaskScheduler::createNew();
    m_env = BasicUsageEnvironment::createNew(*m_scheduler);
    m_controlEvent = m_scheduler->createEventTrigger(onControlEvent);
    return true;
  }

  void setInitialSettings(const Settings& settings) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_settings = settings;
  }

  int run(bool startRtsp) {
    if (!startDBus()) return 1;
    g_stopEventLoop = 0;
    if (startRtsp) {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_settings.rtspEnabled = true;
      m_pendingControl = true;
      m_scheduler->triggerEvent(m_controlEvent, this);
    }
    m_env->taskScheduler().doEventLoop(&g_stopEventLoop);
    daemonLog(LOG_INFO, "Main event loop stopped");
    return 0;
  }

  GVariant* getProperty(const gchar* propertyName) {
    std::lock_guard<std::mutex> lock(m_mutex);
    const Settings& s = m_settings;
    if (!std::strcmp(propertyName, "sourceState")) return g_variant_new_int32(m_sourceRunning ? SOURCE_STATE_RUNNING : SOURCE_STATE_DISABLED);
    if (!std::strcmp(propertyName, "rtspState")) return g_variant_new_int32(m_rtspServer ? SERVER_STATE_RUNNING : (s.rtspEnabled ? SERVER_STATE_IDLE : SERVER_STATE_DISABLED));
    if (!std::strcmp(propertyName, "hlsState")) return g_variant_new_int32(m_hlsServer.running() ? SERVER_STATE_RUNNING : (s.hlsEnabled ? SERVER_STATE_IDLE : SERVER_STATE_DISABLED));
    if (!std::strcmp(propertyName, "upstreamState")) return g_variant_new_int32(UPSTREAM_STATE_DISABLED);
    if (!std::strcmp(propertyName, "rtspClientCount")) return g_variant_new_int32(m_rtspClientCount);
    if (!std::strcmp(propertyName, "hlsClientCount")) return g_variant_new_int32(m_hlsClientCount);
    if (!std::strcmp(propertyName, "inputMode")) return g_variant_new_int32(s.inputMode);
    if (!std::strcmp(propertyName, "encoderIndex")) return g_variant_new_int32(s.encoderIndex);
    if (!std::strcmp(propertyName, "audioBitrate")) return g_variant_new_int32(s.audioBitrate);
    if (!std::strcmp(propertyName, "videoBitrate")) return g_variant_new_int32(s.videoBitrate);
    if (!std::strcmp(propertyName, "videoCodec")) return g_variant_new_string(s.videoCodec.c_str());
    if (!std::strcmp(propertyName, "autoBitrate")) return g_variant_new_boolean(s.autoBitrate);
    if (!std::strcmp(propertyName, "width")) return g_variant_new_int32(s.width);
    if (!std::strcmp(propertyName, "height")) return g_variant_new_int32(s.height);
    if (!std::strcmp(propertyName, "framerate")) return g_variant_new_int32(s.framerate);
    if (!std::strcmp(propertyName, "aspectRatio")) return g_variant_new_int32(s.aspectRatio);
    if (!std::strcmp(propertyName, "interlaced")) return g_variant_new_int32(s.interlaced);
    if (!std::strcmp(propertyName, "gopLength")) return g_variant_new_int32(s.gopLength);
    if (!std::strcmp(propertyName, "gopOnSceneChange")) return g_variant_new_boolean(s.gopOnSceneChange);
    if (!std::strcmp(propertyName, "openGOP")) return g_variant_new_boolean(s.openGOP);
    if (!std::strcmp(propertyName, "bFrames")) return g_variant_new_int32(s.bFrames);
    if (!std::strcmp(propertyName, "pFrames")) return g_variant_new_int32(s.pFrames);
    if (!std::strcmp(propertyName, "slices")) return g_variant_new_int32(s.slices);
    if (!std::strcmp(propertyName, "level")) return g_variant_new_int32(s.level);
    if (!std::strcmp(propertyName, "profile")) return g_variant_new_int32(s.profile);
    if (!std::strcmp(propertyName, "rtspUsername")) return g_variant_new_string(s.rtspUser.c_str());
    if (!std::strcmp(propertyName, "rtspPassword")) return g_variant_new_string(s.rtspPassword.c_str());
    if (!std::strcmp(propertyName, "rtspPath")) return g_variant_new_string(s.rtspPath.c_str());
    if (!std::strcmp(propertyName, "hlsUsername")) return g_variant_new_string(s.hlsUser.c_str());
    if (!std::strcmp(propertyName, "hlsPassword")) return g_variant_new_string(s.hlsPassword.c_str());
    if (!std::strcmp(propertyName, "hlsPath")) return g_variant_new_string(s.hlsPath.c_str());
    if (!std::strcmp(propertyName, "serviceRef")) return g_variant_new_string(s.serviceRef.c_str());
    if (!std::strcmp(propertyName, "uriParameters")) return g_variant_new_string(s.uriParameters.c_str());
    return NULL;
  }

  bool setProperty(const gchar* propertyName, GVariant* value) {
    std::lock_guard<std::mutex> lock(m_mutex);
    Settings& s = m_settings;
    bool changed = false;
    if (!std::strcmp(propertyName, "inputMode")) {
      int newValue = g_variant_get_int32(value);
      if (s.inputMode != newValue) {
        s.inputMode = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "encoderIndex")) {
      int newValue = g_variant_get_int32(value);
      if (newValue < -1 || newValue > 1) return false;
      if (s.encoderIndex != newValue) {
        s.encoderIndex = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "audioBitrate")) {
      int newValue = g_variant_get_int32(value);
      if (s.audioBitrate != newValue) {
        s.audioBitrate = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "videoBitrate")) {
      int newValue = g_variant_get_int32(value);
      if (s.videoBitrate != newValue) {
        s.videoBitrate = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "videoCodec")) {
      std::string newValue = normalizedVideoCodecString(g_variant_get_string(value, NULL));
      if (s.videoCodec != newValue) {
        s.videoCodec = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "autoBitrate")) {
      bool newValue = g_variant_get_boolean(value);
      if (s.autoBitrate != newValue) {
        s.autoBitrate = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "gopLength")) {
      int newValue = g_variant_get_int32(value);
      if (s.gopLength != newValue) {
        s.gopLength = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "gopOnSceneChange")) {
      bool newValue = g_variant_get_boolean(value);
      if (s.gopOnSceneChange != newValue) {
        s.gopOnSceneChange = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "openGOP")) {
      bool newValue = g_variant_get_boolean(value);
      if (s.openGOP != newValue) {
        s.openGOP = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "bFrames")) {
      int newValue = g_variant_get_int32(value);
      if (s.bFrames != newValue) {
        s.bFrames = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "pFrames")) {
      int newValue = g_variant_get_int32(value);
      if (s.pFrames != newValue) {
        s.pFrames = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "slices")) {
      int newValue = g_variant_get_int32(value);
      if (s.slices != newValue) {
        s.slices = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "level")) {
      int newValue = g_variant_get_int32(value);
      if (s.level != newValue) {
        s.level = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "profile")) {
      int newValue = g_variant_get_int32(value);
      if (s.profile != newValue) {
        s.profile = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "framerate")) {
      int newValue = g_variant_get_int32(value);
      if (s.framerate != newValue) {
        s.framerate = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "aspectRatio")) {
      int newValue = g_variant_get_int32(value);
      if (s.aspectRatio != newValue) {
        s.aspectRatio = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "interlaced")) {
      int newValue = g_variant_get_int32(value);
      if (s.interlaced != newValue) {
        s.interlaced = newValue;
        changed = true;
      }
    } else if (!std::strcmp(propertyName, "serviceRef")) {
      std::string newValue = g_variant_get_string(value, NULL);
      if (s.serviceRef != newValue) {
        s.serviceRef = newValue;
        changed = true;
      }
    } else {
      return false;
    }
    if (!changed) return true;
    if (!std::strcmp(propertyName, "serviceRef")) {
      daemonLog(LOG_INFO, "D-Bus property serviceRef set to '%s'", s.serviceRef.c_str());
    } else {
      daemonLog(LOG_INFO, "D-Bus property %s updated", propertyName);
    }
    m_pendingControl = true;
    m_scheduler->triggerEvent(m_controlEvent, this);
    return true;
  }

  bool enableRTSP(bool enabled, const char* path, unsigned port, const char* user, const char* password) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_settings.rtspEnabled = enabled;
    m_settings.rtspPath = path ? path : "stream";
    m_settings.rtspPort = port ? port : DEFAULT_RTSP_PORT;
    m_settings.rtspUser = user ? user : "";
    m_settings.rtspPassword = password ? password : "";
    m_pendingControl = true;
    daemonLog(LOG_INFO, "D-Bus enableRTSP enabled=%d path='%s' port=%u", enabled ? 1 : 0, m_settings.rtspPath.c_str(), m_settings.rtspPort);
    m_scheduler->triggerEvent(m_controlEvent, this);
    return true;
  }

  bool enableHLS(bool enabled, const char* path, unsigned port, const char* user, const char* password) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_settings.hlsEnabled = enabled;
    m_settings.hlsPath = path ? path : "stream";
    m_settings.hlsPort = port ? port : DEFAULT_HLS_PORT;
    m_settings.hlsUser = user ? user : "";
    m_settings.hlsPassword = password ? password : "";
    m_pendingControl = true;
    daemonLog(LOG_INFO, "D-Bus enableHLS enabled=%d path='%s' port=%u", enabled ? 1 : 0, m_settings.hlsPath.c_str(), m_settings.hlsPort);
    m_scheduler->triggerEvent(m_controlEvent, this);
    return true;
  }

  void setResolution(int width, int height) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_settings.width = width;
    m_settings.height = height;
    m_pendingControl = true;
    daemonLog(LOG_INFO, "D-Bus setResolution width=%d height=%d", width, height);
    m_scheduler->triggerEvent(m_controlEvent, this);
  }

private:
  static void onControlEvent(void* data) {
    static_cast<Enigma2Live555App*>(data)->scheduleApplyControl();
  }

  static void onControlApplyTimer(void* data) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(data);
    self->m_controlApplyTask = NULL;
    self->applyControl();
  }

  void scheduleApplyControl() {
    bool explicitStopPending = false;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      explicitStopPending = m_explicitHlsStopRequested > m_explicitHlsStopCompleted;
    }
    if (m_controlApplyTask) {
      m_env->taskScheduler().unscheduleDelayedTask(m_controlApplyTask);
      m_controlApplyTask = NULL;
    }
    m_controlApplyTask = m_env->taskScheduler().scheduleDelayedTask(
      explicitStopPending ? 0 : 200000, onControlApplyTimer, this);
  }

  void applyControl() {
    Settings s;
    bool sourceRunning;
    bool rtspRunning;
    bool hlsRunning;
    bool sourceHlsEnabled;
    bool haveSourceSettings;
    Settings sourceSettings;
    Settings rtspServerSettings;
    Settings hlsServerSettings;
    int rtspClientCount;
    int hlsClientCount;
    uint64_t explicitHlsStopRequest;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (!m_pendingControl) return;
      s = m_settings;
      sourceRunning = m_sourceRunning;
      rtspRunning = m_rtspServer != NULL;
      hlsRunning = m_hlsServer.running();
      sourceHlsEnabled = m_sourceHlsEnabled;
      haveSourceSettings = m_haveSourceSettings;
      sourceSettings = m_sourceSettings;
      rtspServerSettings = m_rtspServerSettings;
      hlsServerSettings = m_hlsServerSettings;
      rtspClientCount = m_rtspClientCount;
      hlsClientCount = m_hlsClientCount;
      explicitHlsStopRequest = m_explicitHlsStopRequested;
      m_pendingControl = false;
    }

    bool dreamSourceBackend = haveDreamSourceBackend();
    bool sourceBackendAvailable = dreamSourceBackend || !s.serviceRef.empty();
    bool hlsClientsNeedSource = s.hlsEnabled && hlsClientCount > 0 && sourceBackendAvailable;
    bool wantSourceHls = hlsClientsNeedSource;
    daemonLog(LOG_INFO,
      "Apply control rtsp=%d hls=%d dreamSource=%d sourceRunning=%d rtspClients=%d hlsClients=%d serviceRef='%s' encoder=%d videoBitrate=%d audioBitrate=%d videoCodec=%s width=%d height=%d framerate=%d aspectRatio=%d interlaced=%d",
      s.rtspEnabled ? 1 : 0, s.hlsEnabled ? 1 : 0, dreamSourceBackend ? 1 : 0, sourceRunning ? 1 : 0,
      rtspClientCount, hlsClientCount,
      s.serviceRef.c_str(), s.encoderIndex, s.videoBitrate, s.audioBitrate, normalizedVideoCodec(s).c_str(), s.width, s.height, s.framerate,
      s.aspectRatio, s.interlaced);
    daemonLog(LOG_INFO,
      "Encoder detail inputMode=%d profile=%d level=%d gopLength=%d gopScene=%d openGOP=%d bFrames=%d pFrames=%d slices=%d",
      s.inputMode, s.profile, s.level, s.gopLength, s.gopOnSceneChange ? 1 : 0,
      s.openGOP ? 1 : 0, s.bFrames, s.pFrames, s.slices);
    if (dreamSourceBackend) {
      DreamVideoCaps videoCaps = normalizedDreamVideoCaps(s);
      daemonLog(LOG_INFO, "Dreamsource caps width=%d height=%d framerate=%d/%d profile=%s",
        videoCaps.width, videoCaps.height,
        videoCaps.framerate.numerator, videoCaps.framerate.denominator,
        h264ProfileName(s));
      int requestedWidth = normalizedDimension(s.width, 720);
      int requestedHeight = normalizedDimension(s.height, 576);
      if (videoCaps.width != requestedWidth || videoCaps.height != requestedHeight) {
        daemonLog(LOG_WARNING,
          "Dreamsource does not support requested resolution %dx%d; using %dx%d",
          requestedWidth, requestedHeight, videoCaps.width, videoCaps.height);
      }
      GstFraction requestedFramerate = normalizedFramerate(s);
      if (!sameFraction(videoCaps.framerate, requestedFramerate)) {
        daemonLog(LOG_WARNING,
          "Dreamsource does not support requested framerate %d/%d; using %d/%d",
          requestedFramerate.numerator, requestedFramerate.denominator,
          videoCaps.framerate.numerator, videoCaps.framerate.denominator);
      }
    }
    if (s.hlsEnabled && hlsClientCount > 0 && !sourceBackendAvailable) {
      emitEncoderError("HLS needs Dreamsource or an Enigma2 service reference");
    }
    bool rtspClientsNeedSource = s.rtspEnabled && rtspClientCount > 0;
    bool sourceNeeded = hlsClientsNeedSource || rtspClientsNeedSource;

    // HLS is an in-memory consumer of the existing appsink. It is not a
    // separate GStreamer branch, so enabling/disabling HLS must not restart
    // an otherwise unchanged source pipeline.
    bool sourceShapeChanged = sourceRunning && haveSourceSettings &&
      !sourceSettingsEqual(sourceSettings, s, dreamSourceBackend, false);
    bool restartSource = sourceRunning && sourceNeeded && sourceShapeChanged;
    if (sourceShapeChanged) {
      daemonLog(LOG_INFO, "Restarting source for encoder setting change");
    }

    if (sourceNeeded && (!sourceRunning || restartSource) && pathExists(CLASSIC_ENCODER_LOCK_FILE)) {
      emitEncoderError("Encoder busy: classic transcoding client is active");
      sourceNeeded = false;
    }

    if (sourceNeeded && (!sourceRunning || restartSource)) {
      if (restartSource) {
        m_gstSource.stop();
        m_hlsSegments.stop();
        sourceRunning = false;
        sourceHlsEnabled = false;
        {
          std::lock_guard<std::mutex> lock(m_mutex);
          m_sourceRunning = false;
          m_sourceHlsEnabled = false;
          m_haveSourceSettings = false;
        }
      }
      if (wantSourceHls) m_hlsSegments.start(
        hlsBaseName(s), hlsTargetDurationSeconds(), HLS_MAX_BUFFERED_SEGMENTS,
        normalizedVideoCodec(s), s.width, s.height);
      else m_hlsSegments.stop();

      sourceRunning = m_gstSource.start(defaultPipeline(s, wantSourceHls), s, rtspClientsNeedSource);
      if (!sourceRunning) m_hlsSegments.stop();
      sourceHlsEnabled = sourceRunning ? wantSourceHls : false;
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_sourceRunning = sourceRunning;
        m_sourceHlsEnabled = sourceHlsEnabled;
        m_haveSourceSettings = sourceRunning;
        if (sourceRunning) m_sourceSettings = s;
      }
      emitSignal("sourceStateChanged", g_variant_new("(b)", sourceRunning ? TRUE : FALSE));
      if (!sourceRunning) emitEncoderError(m_gstSource.lastError());
    } else if (!sourceNeeded && sourceRunning) {
      m_gstSource.stop();
      m_hlsSegments.stop();
      sourceRunning = false;
      sourceHlsEnabled = false;
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_sourceRunning = false;
        m_sourceHlsEnabled = false;
        m_haveSourceSettings = false;
      }
      emitSignal("sourceStateChanged", g_variant_new("(b)", FALSE));
    } else if (sourceRunning) {
      if (wantSourceHls && !sourceHlsEnabled) {
        m_hlsSegments.start(
          hlsBaseName(s), hlsTargetDurationSeconds(), HLS_MAX_BUFFERED_SEGMENTS,
          normalizedVideoCodec(s), s.width, s.height);
        sourceHlsEnabled = true;
        {
          std::lock_guard<std::mutex> lock(m_mutex);
          m_sourceHlsEnabled = true;
        }
        daemonLog(LOG_INFO, "Enabled HLS segment ring without restarting source pipeline");
      } else if (!wantSourceHls && sourceHlsEnabled) {
        m_hlsSegments.stop();
        sourceHlsEnabled = false;
        {
          std::lock_guard<std::mutex> lock(m_mutex);
          m_sourceHlsEnabled = false;
        }
        daemonLog(LOG_INFO, "Disabled HLS segment ring without restarting source pipeline");
      }
      m_gstSource.setRtspBufferEnabled(rtspClientsNeedSource);
      m_gstSource.applySettings(s);
    }

    if (s.hlsEnabled && hlsRunning) {
      m_hlsSegments.setBootstrapDefaults(
        hlsBaseName(s), normalizedVideoCodec(s), s.width, s.height);
    }

    if (hlsRunning && s.hlsEnabled && !hlsServerSettingsEqual(hlsServerSettings, s)) {
      daemonLog(LOG_INFO, "Restarting HLS HTTP server for endpoint setting change");
      stopHlsServer();
      hlsRunning = false;
    }
    if (s.hlsEnabled && !hlsRunning) {
      startHlsServer(s);
    } else if (!s.hlsEnabled && hlsRunning) {
      stopHlsServer();
    }

    if (rtspRunning && s.rtspEnabled && !rtspServerSettingsEqual(rtspServerSettings, s)) {
      daemonLog(LOG_INFO, "Restarting RTSP server for endpoint setting change");
      stopRtspServer();
      rtspRunning = false;
    }
    if (s.rtspEnabled && !rtspRunning) {
      startRtspServer(s);
    } else if (!s.rtspEnabled && rtspRunning) {
      stopRtspServer();
    }

    if (explicitHlsStopRequest > 0) {
      bool completed = false;
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (explicitHlsStopRequest > m_explicitHlsStopCompleted) {
          m_explicitHlsStopCompleted = explicitHlsStopRequest;
          completed = true;
        }
      }
      if (completed) m_explicitHlsStopCondition.notify_all();
    }
  }

  void startHlsServer(const Settings& s) {
    m_hlsSegments.setBootstrapDefaults(
      hlsBaseName(s), normalizedVideoCodec(s), s.width, s.height);
    if (!m_hlsServer.start(hlsPlaylistName(s), s.hlsPort, &m_hlsSegments,
          onUriParameters, this, onHlsClientCountChanged, this,
          onHlsExplicitStop, this)) {
      emitEncoderError("Failed to start HLS HTTP server");
      return;
    }
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_hlsServerSettings = s;
    }
    daemonLog(LOG_INFO, "Started HLS HTTP server on port %u path='%s.m3u8' workers=%u requestRead=complete bootstrap=%s",
      s.hlsPort, hlsBaseName(s).c_str(), HLS_HTTP_WORKER_COUNT,
      hlsBootstrapEnabled() ? "embedded-ts" : "off");
    emitSignal("hlsStateChanged", g_variant_new("(b)", TRUE));
  }

  void stopHlsServer() {
    if (!m_hlsServer.running()) return;
    m_hlsServer.stop();
    daemonLog(LOG_INFO, "Stopped HLS HTTP server");
    emitSignal("hlsStateChanged", g_variant_new("(b)", FALSE));
  }

  void startRtspServer(const Settings& s) {
    UserAuthenticationDatabase* authDB = NULL;
    if (!s.rtspUser.empty()) {
      authDB = new UserAuthenticationDatabase;
      authDB->addUserRecord(s.rtspUser.c_str(), s.rtspPassword.c_str());
    }
    RTSPServer* server = QueryAwareRTSPServer::createNew(*m_env, Port(s.rtspPort), authDB, onUriParameters, this);
    if (!server) {
      delete authDB;
      *m_env << "Failed to create RTSP server: " << m_env->getResultMsg() << "\n";
      emitEncoderError(std::string("Failed to create RTSP server: ") + m_env->getResultMsg());
      return;
    }
    ServerMediaSession* sms = ServerMediaSession::createNew(*m_env, s.rtspPath.c_str(), s.rtspPath.c_str(), "Enigma2 live stream");
    sms->addSubsession(Enigma2TsSubsession::createNew(*m_env, m_tsBuffer, onRtspClientStart, onRtspClientStop, this));
    server->addServerMediaSession(sms);
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_rtspServer = server;
      m_rtspServerSettings = s;
    }
    daemonLog(LOG_INFO, "Started RTSP server on port %u path='%s'", s.rtspPort, s.rtspPath.c_str());
    emitSignal("rtspStateChanged", g_variant_new("(b)", TRUE));
  }

  void stopRtspServer() {
    RTSPServer* server = NULL;
    bool stopSource = false;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      server = m_rtspServer;
      m_rtspServer = NULL;
      stopSource = m_sourceRunning && !m_sourceHlsEnabled;
    }
    if (!server) return;
    if (m_rtspSourceStopTask) {
      m_env->taskScheduler().unscheduleDelayedTask(m_rtspSourceStopTask);
      m_rtspSourceStopTask = NULL;
    }
    Medium::close(server);
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_rtspClientCount = 0;
    }
    m_tsBuffer.logStats("server-stop");
    m_gstSource.setRtspBufferEnabled(false);
    if (stopSource) {
      m_gstSource.stop();
      m_hlsSegments.stop();
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_sourceRunning = false;
        m_sourceHlsEnabled = false;
        m_haveSourceSettings = false;
      }
      emitSignal("sourceStateChanged", g_variant_new("(b)", FALSE));
    }
    daemonLog(LOG_INFO, "Stopped RTSP server");
    emitSignal("rtspClientCountChanged", g_variant_new("(is)", 0, ""));
    emitSignal("rtspStateChanged", g_variant_new("(b)", FALSE));
  }

  void updateUriParameters(const char* parameters) {
    if (!parameters || !*parameters) return;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (m_settings.uriParameters == parameters) return;
      m_settings.uriParameters = parameters;
    }
    daemonLog(LOG_INFO, "Received URI parameters: %s", parameters);
    emitSignal("uriParametersChanged", g_variant_new("(s)", parameters));
  }

  static void onUriParameters(const char* parameters, void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    if (self) self->updateUriParameters(parameters);
  }

  void updateHlsClientCount(int count, const char* client) {
    bool changed = false;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      changed = m_hlsClientCount != count;
      m_hlsClientCount = count;
      if (changed) {
        if (count == 0 && m_rtspClientCount == 0) m_settings.uriParameters.clear();
        m_pendingControl = true;
      }
    }
    if (!changed) return;
    daemonLog(LOG_INFO, "HLS client count=%d%s%s", count, client && *client ? " client=" : "", client && *client ? client : "");
    if (count == 0 && m_hlsServer.running()) m_hlsServer.logStats("client-idle");
    m_scheduler->triggerEvent(m_controlEvent, this);
    emitSignal("hlsClientCountChanged", g_variant_new("(is)", count, client ? client : ""));
  }

  static void onHlsClientCountChanged(int count, const char* client, void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    if (self) self->updateHlsClientCount(count, client);
  }

  bool requestExplicitHlsStop(const char* client) {
    uint64_t requestId;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      requestId = ++m_explicitHlsStopRequested;
      m_pendingControl = true;
    }
    daemonLog(LOG_INFO, "HLS explicit source stop requested id=%llu%s%s",
      static_cast<unsigned long long>(requestId),
      client && *client ? " client=" : "", client && *client ? client : "");
    m_scheduler->triggerEvent(m_controlEvent, this);

    std::unique_lock<std::mutex> lock(m_mutex);
    const bool completed = m_explicitHlsStopCondition.wait_for(
      lock, std::chrono::milliseconds(HLS_EXPLICIT_STOP_WAIT_MS),
      [this, requestId] { return m_explicitHlsStopCompleted >= requestId; });
    if (!completed) {
      daemonLog(LOG_WARNING, "HLS explicit source stop timed out id=%llu",
        static_cast<unsigned long long>(requestId));
    }
    return completed;
  }

  static bool onHlsExplicitStop(const char* client, void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    return self ? self->requestExplicitHlsStop(client) : false;
  }

  static bool onRtspClientStart(unsigned clientSessionId, const char* client, void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    return self ? self->startSourceForRtspClient(clientSessionId, client) : false;
  }

  static void onRtspClientStop(unsigned clientSessionId, const char* client, void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    if (self) self->stopSourceForRtspClient(clientSessionId, client);
  }

  static void onRtspSourceStopTimer(void* userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    if (self) self->stopSourceAfterRtspGrace();
  }

  bool startSourceForRtspClient(unsigned clientSessionId, const char* client) {
    Settings s;
    bool sourceRunning;
    int clientCount;
    if (m_rtspSourceStopTask) {
      m_env->taskScheduler().unscheduleDelayedTask(m_rtspSourceStopTask);
      m_rtspSourceStopTask = NULL;
      daemonLog(LOG_INFO, "Cancelled delayed RTSP source stop");
    }
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      s = m_settings;
      sourceRunning = m_sourceRunning;
      clientCount = ++m_rtspClientCount;
    }
    daemonLog(LOG_INFO, "RTSP client %u start count=%d%s%s", clientSessionId, clientCount,
      client && *client ? " client=" : "", client && *client ? client : "");
    emitSignal("rtspClientCountChanged", g_variant_new("(is)", clientCount, client ? client : ""));

    if (!sourceRunning) {
      bool started = m_gstSource.start(defaultPipeline(s, false), s, true);
      {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (started) {
          m_sourceRunning = true;
          m_sourceHlsEnabled = false;
          m_haveSourceSettings = true;
          m_sourceSettings = s;
        } else if (m_rtspClientCount > 0) {
          --m_rtspClientCount;
          clientCount = m_rtspClientCount;
        }
      }
      emitSignal("sourceStateChanged", g_variant_new("(b)", started ? TRUE : FALSE));
      if (!started) {
        emitSignal("rtspClientCountChanged", g_variant_new("(is)", clientCount, client ? client : ""));
        emitEncoderError(m_gstSource.lastError());
        return false;
      }
    } else {
      m_gstSource.setRtspBufferEnabled(true);
    }
    return true;
  }

  void stopSourceForRtspClient(unsigned clientSessionId, const char* client) {
    bool scheduleStop = false;
    int clientCount;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      if (m_rtspClientCount > 0) --m_rtspClientCount;
      clientCount = m_rtspClientCount;
      scheduleStop = m_rtspClientCount == 0 && m_sourceRunning && !m_sourceHlsEnabled;
    }

    daemonLog(LOG_INFO, "RTSP client %u stop count=%d%s%s", clientSessionId, clientCount,
      client && *client ? " client=" : "", client && *client ? client : "");
    emitSignal("rtspClientCountChanged", g_variant_new("(is)", clientCount, client ? client : ""));

    if (clientCount == 0) {
      m_tsBuffer.logStats("client-idle");
      m_gstSource.setRtspBufferEnabled(false);
    }

    if (scheduleStop && !m_rtspSourceStopTask) {
      int64_t delayUs = rtspSourceStopDelayUs();
      if (delayUs <= 0) {
        daemonLog(LOG_INFO, "Stopping RTSP source immediately after last client");
        stopSourceAfterRtspGrace();
      } else {
        m_rtspSourceStopTask = m_env->taskScheduler().scheduleDelayedTask(delayUs, onRtspSourceStopTimer, this);
        daemonLog(LOG_INFO, "Scheduled RTSP source stop in %lld us", static_cast<long long>(delayUs));
      }
    }
  }

  void stopSourceAfterRtspGrace() {
    bool stopSource = false;
    m_rtspSourceStopTask = NULL;
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      stopSource = m_rtspClientCount == 0 && m_sourceRunning && !m_sourceHlsEnabled;
    }
    if (!stopSource) {
      daemonLog(LOG_INFO, "Skipped delayed RTSP source stop; clients or HLS active");
      return;
    }

    daemonLog(LOG_INFO, "Stopping RTSP source after grace timeout");
    m_gstSource.stop();
    m_hlsSegments.stop();
    {
      std::lock_guard<std::mutex> lock(m_mutex);
      m_sourceRunning = false;
      m_sourceHlsEnabled = false;
      m_haveSourceSettings = false;
    }
    emitSignal("sourceStateChanged", g_variant_new("(b)", FALSE));
  }

  void emitEncoderError(const std::string& message) {
    const std::string text = message.empty() ? "Encoder error" : message;
    daemonLog(LOG_WARNING, "%s", text.c_str());
    emitSignal("encoderError", g_variant_new("(s)", text.c_str()));
  }

  static std::string defaultPipeline(const Settings& settings, bool enableHls) {
    const char* pipeline = std::getenv(PIPELINE_ENV);
    if (pipeline && *pipeline) return pipeline;

    bool haveDreamSource = haveDreamSourceBackend();

    if (haveDreamSource) {
      bool allVideoOnly = envEnabled(VIDEO_ONLY_ENV);
      bool rtspVideoOnly = allVideoOnly || envEnabled(RTSP_VIDEO_ONLY_ENV);
      if (allVideoOnly) {
        daemonLog(LOG_INFO, "HLS/RTSP video-only diagnostic mode enabled");
      }
      if (rtspVideoOnly) {
        daemonLog(LOG_INFO, "RTSP video-only diagnostic mode enabled");
      }
      if (enableHls) daemonLog(LOG_INFO, "HLS uses in-memory TS segment ring from RTSP appsink");
      if (rtspVideoOnly) {
        return "mpegtsmux name=mux alignment=7 ! appsink name=rtsp_sink emit-signals=true sync=false max-buffers=64 drop=false "
               "dreamvideosource name=dreamvideosource0 ! " +
               dreamVideoCapsFilter(settings) +
               " ! " + dreamH264LiveChain() + " ! " +
               LIVE_QUEUE +
               " ! identity name=mux_video_gate signal-handoffs=true ! mux.";
      }
      return "mpegtsmux name=mux alignment=7 ! appsink name=rtsp_sink emit-signals=true sync=false max-buffers=64 drop=false "
             "dreamvideosource name=dreamvideosource0 ! " +
             dreamVideoCapsFilter(settings) +
             " ! " + dreamH264LiveChain() + " ! " +
             LIVE_QUEUE +
             " ! identity name=mux_video_gate signal-handoffs=true ! mux. "
             "dreamaudiosource name=dreamaudiosource0 ! aacparse ! " +
             LIVE_QUEUE +
             " ! valve name=mux_audio_valve drop=true drop-mode=forward-sticky-events ! mux.";
    }

    if (settings.serviceRef.empty()) {
      daemonLog(LOG_WARNING, "OpenATV HTTP encoder backend needs a service reference");
      return "";
    }

    if (!gstElementAvailable("souphttpsrc")) {
      daemonLog(LOG_WARNING, "OpenATV HTTP encoder backend needs GStreamer element souphttpsrc");
      return "";
    }
    std::string pipelineDescription =
      "souphttpsrc name=openatvsrc is-live=true do-timestamp=true location=";
    pipelineDescription += gstQuoted(openAtvTranscodingUrl(settings));
    pipelineDescription += " ! queue ";
    if (envEnabled(USE_TSPARSE_ENV)) {
      if (!gstElementAvailable("tsparse")) {
        daemonLog(LOG_WARNING, "OpenATV HTTP encoder backend requested tsparse but GStreamer element tsparse is missing");
        return "";
      }
      pipelineDescription += " ! tsparse set-timestamps=true ";
    }
    pipelineDescription += " ! appsink name=rtsp_sink emit-signals=true sync=false max-buffers=64 drop=false";
    return pipelineDescription;
  }

  bool startDBus() {
    GError* error = NULL;
    m_introspection = g_dbus_node_info_new_for_xml(introspectionXml(), &error);
    if (!m_introspection) {
      daemonLog(LOG_WARNING, "D-Bus introspection failed: %s", error ? error->message : "unknown");
      if (error) g_error_free(error);
      return false;
    }
    m_dbusLoop = g_main_loop_new(NULL, FALSE);
    try {
      m_dbusThread = std::thread([this]() {
        m_busOwnerId = g_bus_own_name(G_BUS_TYPE_SYSTEM, DBUS_BUS_NAME,
          G_BUS_NAME_OWNER_FLAGS_NONE,
          onBusAcquired, NULL, NULL, this, NULL);
        g_main_loop_run(m_dbusLoop);
        if (m_busOwnerId) {
          g_bus_unown_name(m_busOwnerId);
          m_busOwnerId = 0;
        }
      });
    } catch (...) {
      g_main_loop_unref(m_dbusLoop);
      m_dbusLoop = NULL;
      return false;
    }
    return true;
  }

  void stopDBus() {
    if (m_dbusLoop) {
      g_main_loop_quit(m_dbusLoop);
    }
    if (m_dbusThread.joinable()) {
      m_dbusThread.join();
    }
    if (m_dbusLoop) {
      g_main_loop_unref(m_dbusLoop);
      m_dbusLoop = NULL;
    }
    if (m_dbusConnection) {
      g_object_unref(m_dbusConnection);
      m_dbusConnection = NULL;
    }
  }

  static void onBusAcquired(GDBusConnection* connection, const gchar* /*name*/, gpointer userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    self->m_dbusConnection = static_cast<GDBusConnection*>(g_object_ref(connection));
    static const GDBusInterfaceVTable vtable = {
      onMethodCall,
      onGetProperty,
      onSetProperty
    };
    g_dbus_connection_register_object(connection,
      DBUS_OBJECT_PATH,
      self->m_introspection->interfaces[0],
      &vtable,
      self,
      NULL,
      NULL);
  }

  static void onMethodCall(GDBusConnection* /*connection*/, const gchar* /*sender*/, const gchar* /*objectPath*/,
                           const gchar* /*interfaceName*/, const gchar* methodName, GVariant* parameters,
                           GDBusMethodInvocation* invocation, gpointer userData) {
    Enigma2Live555App* self = static_cast<Enigma2Live555App*>(userData);
    if (!std::strcmp(methodName, "enableRTSP")) {
      gboolean enabled;
      const char* path;
      guint32 port;
      const char* user;
      const char* password;
      g_variant_get(parameters, "(bsuss)", &enabled, &path, &port, &user, &password);
      bool result = self->enableRTSP(enabled, path, port, user, password);
      g_dbus_method_invocation_return_value(invocation, g_variant_new("(b)", result ? TRUE : FALSE));
    } else if (!std::strcmp(methodName, "enableHLS")) {
      gboolean enabled;
      const char* path;
      guint32 port;
      const char* user;
      const char* password;
      g_variant_get(parameters, "(bsuss)", &enabled, &path, &port, &user, &password);
      bool result = self->enableHLS(enabled, path, port, user, password);
      g_dbus_method_invocation_return_value(invocation, g_variant_new("(b)", result ? TRUE : FALSE));
    } else if (!std::strcmp(methodName, "setResolution")) {
      gint32 width;
      gint32 height;
      g_variant_get(parameters, "(ii)", &width, &height);
      self->setResolution(width, height);
      g_dbus_method_invocation_return_value(invocation, NULL);
    } else {
      g_dbus_method_invocation_return_error(invocation, G_IO_ERROR, G_IO_ERROR_NOT_SUPPORTED, "Unsupported method");
    }
  }

  static GVariant* onGetProperty(GDBusConnection* /*connection*/, const gchar* /*sender*/, const gchar* /*objectPath*/,
                                 const gchar* /*interfaceName*/, const gchar* propertyName, GError** /*error*/,
                                 gpointer userData) {
    return static_cast<Enigma2Live555App*>(userData)->getProperty(propertyName);
  }

  static gboolean onSetProperty(GDBusConnection* /*connection*/, const gchar* /*sender*/, const gchar* /*objectPath*/,
                                const gchar* /*interfaceName*/, const gchar* propertyName, GVariant* value,
                                GError** error, gpointer userData) {
    if (static_cast<Enigma2Live555App*>(userData)->setProperty(propertyName, value)) {
      return TRUE;
    }
    g_set_error(error, G_IO_ERROR, G_IO_ERROR_NOT_SUPPORTED, "Unsupported property: %s", propertyName);
    return FALSE;
  }

  void emitSignal(const char* name, GVariant* parameters) {
    if (!m_dbusConnection) return;
    g_dbus_connection_emit_signal(m_dbusConnection,
      NULL,
      DBUS_OBJECT_PATH,
      DBUS_INTERFACE,
      name,
      parameters,
      NULL);
  }

  static const char* introspectionXml() {
    return
      "<node>"
      " <interface name='org.enigma2.Live555'>"
      "  <method name='enableRTSP'><arg type='b' direction='in'/><arg type='s' direction='in'/><arg type='u' direction='in'/><arg type='s' direction='in'/><arg type='s' direction='in'/><arg type='b' direction='out'/></method>"
      "  <method name='enableHLS'><arg type='b' direction='in'/><arg type='s' direction='in'/><arg type='u' direction='in'/><arg type='s' direction='in'/><arg type='s' direction='in'/><arg type='b' direction='out'/></method>"
      "  <method name='setResolution'><arg type='i' direction='in'/><arg type='i' direction='in'/></method>"
      "  <signal name='sourceStateChanged'><arg type='b'/></signal>"
      "  <signal name='rtspStateChanged'><arg type='b'/></signal>"
      "  <signal name='hlsStateChanged'><arg type='b'/></signal>"
      "  <signal name='rtspClientCountChanged'><arg type='i'/><arg type='s'/></signal>"
      "  <signal name='hlsClientCountChanged'><arg type='i'/><arg type='s'/></signal>"
      "  <signal name='uriParametersChanged'><arg type='s'/></signal>"
      "  <signal name='encoderError'><arg type='s'/></signal>"
      "  <signal name='ping'/>"
      "  <property name='sourceState' type='i' access='read'/>"
      "  <property name='rtspState' type='i' access='read'/>"
      "  <property name='hlsState' type='i' access='read'/>"
      "  <property name='upstreamState' type='i' access='read'/>"
      "  <property name='rtspClientCount' type='i' access='read'/>"
      "  <property name='hlsClientCount' type='i' access='read'/>"
      "  <property name='inputMode' type='i' access='readwrite'/>"
      "  <property name='encoderIndex' type='i' access='readwrite'/>"
      "  <property name='audioBitrate' type='i' access='readwrite'/>"
      "  <property name='videoBitrate' type='i' access='readwrite'/>"
      "  <property name='videoCodec' type='s' access='readwrite'/>"
      "  <property name='autoBitrate' type='b' access='readwrite'/>"
      "  <property name='width' type='i' access='read'/>"
      "  <property name='height' type='i' access='read'/>"
      "  <property name='framerate' type='i' access='readwrite'/>"
      "  <property name='aspectRatio' type='i' access='readwrite'/>"
      "  <property name='interlaced' type='i' access='readwrite'/>"
      "  <property name='gopLength' type='i' access='readwrite'/>"
      "  <property name='gopOnSceneChange' type='b' access='readwrite'/>"
      "  <property name='openGOP' type='b' access='readwrite'/>"
      "  <property name='bFrames' type='i' access='readwrite'/>"
      "  <property name='pFrames' type='i' access='readwrite'/>"
      "  <property name='slices' type='i' access='readwrite'/>"
      "  <property name='level' type='i' access='readwrite'/>"
      "  <property name='profile' type='i' access='readwrite'/>"
      "  <property name='rtspUsername' type='s' access='read'/>"
      "  <property name='rtspPassword' type='s' access='read'/>"
      "  <property name='rtspPath' type='s' access='read'/>"
      "  <property name='hlsUsername' type='s' access='read'/>"
      "  <property name='hlsPassword' type='s' access='read'/>"
      "  <property name='hlsPath' type='s' access='read'/>"
      "  <property name='serviceRef' type='s' access='readwrite'/>"
      "  <property name='uriParameters' type='s' access='read'/>"
      " </interface>"
      "</node>";
  }

  std::mutex m_mutex;
  Settings m_settings;
  Settings m_sourceSettings;
  Settings m_rtspServerSettings;
  Settings m_hlsServerSettings;
  bool m_pendingControl = false;
  bool m_sourceRunning = false;
  bool m_sourceHlsEnabled = false;
  bool m_haveSourceSettings = false;
  int m_rtspClientCount = 0;
  int m_hlsClientCount = 0;
  std::condition_variable m_explicitHlsStopCondition;
  uint64_t m_explicitHlsStopRequested = 0;
  uint64_t m_explicitHlsStopCompleted = 0;

  TaskScheduler* m_scheduler = NULL;
  UsageEnvironment* m_env = NULL;
  EventTriggerId m_controlEvent = 0;
  RTSPServer* m_rtspServer = NULL;
  TaskToken m_controlApplyTask = NULL;
  TaskToken m_rtspSourceStopTask = NULL;

  GstTsBuffer m_tsBuffer;
  HlsSegmentBuffer m_hlsSegments;
  GstPipelineSource m_gstSource;
  HlsHttpServer m_hlsServer;

  GDBusNodeInfo* m_introspection = NULL;
  GDBusConnection* m_dbusConnection = NULL;
  GMainLoop* m_dbusLoop = NULL;
  guint m_busOwnerId = 0;
  std::thread m_dbusThread;
};

} // namespace

int main(int argc, char** argv) {
  openlog("enigma2-live555", LOG_PID, LOG_DAEMON);
  Settings settings;
  bool startRtsp = false;
  for (int i = 1; i < argc; ++i) {
    const char* arg = argv[i];
    const char* value = NULL;
    bool matched = false;

    if (!std::strcmp(arg, "--help") || !std::strcmp(arg, "-h")) {
      printUsage(argv[0]);
      closelog();
      return 0;
    }
    if (!std::strcmp(arg, "--rtsp")) {
      startRtsp = true;
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--rtsp-port", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseUnsignedOption("--rtsp-port", value, &settings.rtspPort)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--rtsp-path", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      settings.rtspPath = value;
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--service-ref", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      settings.serviceRef = value;
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--encoder", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!std::strcmp(value, "auto")) {
        settings.encoderIndex = -1;
      } else if (!parseIntOption("--encoder", value, &settings.encoderIndex) || settings.encoderIndex < -1 || settings.encoderIndex > 1) {
        std::fprintf(stderr, "Invalid encoder selection: %s\n", value);
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--video-bitrate", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--video-bitrate", value, &settings.videoBitrate)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--video-codec", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      settings.videoCodec = normalizedVideoCodecString(value);
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--audio-bitrate", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--audio-bitrate", value, &settings.audioBitrate)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--width", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--width", value, &settings.width)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--height", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--height", value, &settings.height)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--framerate", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--framerate", value, &settings.framerate)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--aspect-ratio", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--aspect-ratio", value, &settings.aspectRatio)) {
        closelog();
        return 2;
      }
      continue;
    }

    if (!readOptionValue(i, argc, argv, "--interlaced", &value, &matched)) {
      closelog();
      return 2;
    }
    if (matched) {
      if (!parseIntOption("--interlaced", value, &settings.interlaced)) {
        closelog();
        return 2;
      }
      continue;
    }

    std::fprintf(stderr, "Unknown option: %s\n", arg);
    printUsage(argv[0]);
    closelog();
    return 2;
  }

  Enigma2Live555App app;
  if (!app.init(argc, argv)) {
    closelog();
    return 1;
  }
  signal(SIGTERM, handleStopSignal);
  signal(SIGINT, handleStopSignal);
  app.setInitialSettings(settings);
  int result = app.run(startRtsp);
  closelog();
  return result;
}
