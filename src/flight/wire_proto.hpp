// src/flight/wire_proto.hpp
//
// Minimal protobuf (proto3) wire codec for the few mosaicod >= 0.8 messages
// this SDK sends and reads. mosaicod 0.8 moved every Flight command, action
// body and app_metadata blob from JSON to protobuf (mosaico
// proto/mosaico/v1/*.proto). The SDK needs six messages, so they are encoded
// and decoded by hand, like the ticket decoding in mosaico_client.cpp, instead
// of adding protoc code generation to every consumer's build.
//
// Field numbers below are those of mosaico proto/mosaico/v1 at mosaicod 0.9.0.
// Unknown fields are skipped, so newer servers that add fields still decode.
#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "flight/metadata.hpp"
#include "flight/types.hpp"

namespace mosaico::wire {

enum class WireType : uint8_t { kVarint = 0, kFixed64 = 1, kLengthDelimited = 2, kFixed32 = 5 };

class Writer {
 public:
  void varintField(uint32_t field, uint64_t v) {
    tag(field, WireType::kVarint);
    varint(v);
  }
  void bytesField(uint32_t field, std::string_view bytes) {
    tag(field, WireType::kLengthDelimited);
    varint(bytes.size());
    out_.append(bytes.data(), bytes.size());
  }
  const std::string& str() const {
    return out_;
  }

 private:
  void varint(uint64_t v) {
    while (v >= 0x80) {
      out_.push_back(static_cast<char>((v & 0x7F) | 0x80));
      v >>= 7;
    }
    out_.push_back(static_cast<char>(v));
  }
  void tag(uint32_t field, WireType type) {
    varint((static_cast<uint64_t>(field) << 3) | static_cast<uint8_t>(type));
  }
  std::string out_;
};

// Iterates the fields of one message. `next()` returns false at the end of the
// buffer or on malformed input; `ok()` tells the two apart.
class Reader {
 public:
  explicit Reader(std::string_view buf) : buf_(buf) {}

  bool next() {
    if (pos_ >= buf_.size()) {
      return false;
    }
    // A field whose wire type is not the expected one reads as 0 / empty.
    value_ = 0;
    bytes_ = {};
    uint64_t key = 0;
    if (!readVarint(key)) {
      return fail();
    }
    field_ = static_cast<uint32_t>(key >> 3);
    type_ = static_cast<WireType>(key & 0x7);
    switch (type_) {
      case WireType::kVarint:
        return readVarint(value_) || fail();
      case WireType::kFixed64:
        return skip(8);
      case WireType::kFixed32:
        return skip(4);
      case WireType::kLengthDelimited: {
        uint64_t len = 0;
        if (!readVarint(len) || len > buf_.size() - pos_) {
          return fail();
        }
        bytes_ = buf_.substr(pos_, static_cast<size_t>(len));
        pos_ += static_cast<size_t>(len);
        return true;
      }
      default:
        return fail();
    }
  }

  uint32_t field() const {
    return field_;
  }
  bool isVarint() const {
    return type_ == WireType::kVarint;
  }
  bool isBytes() const {
    return type_ == WireType::kLengthDelimited;
  }
  uint64_t u64() const {
    return value_;
  }
  int64_t i64() const {
    return static_cast<int64_t>(value_);
  }
  std::string_view bytes() const {
    return bytes_;
  }
  bool ok() const {
    return ok_;
  }

 private:
  bool readVarint(uint64_t& v) {
    v = 0;
    for (unsigned shift = 0; shift < 64 && pos_ < buf_.size(); shift += 7) {
      const auto b = static_cast<uint8_t>(buf_[pos_++]);
      v |= static_cast<uint64_t>(b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return true;
      }
    }
    return false;
  }
  bool skip(size_t n) {
    if (n > buf_.size() - pos_) {
      return fail();
    }
    pos_ += n;
    return true;
  }
  bool fail() {
    ok_ = false;
    return false;
  }

  std::string_view buf_;
  size_t pos_ = 0;
  uint32_t field_ = 0;
  WireType type_ = WireType::kVarint;
  uint64_t value_ = 0;
  std::string_view bytes_;
  bool ok_ = true;
};

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

// flight.GetFlightInfoCmd { string locator = 1; time.TimestampRange timestamp_range = 2; }
// time.TimestampRange { optional int64 start_ns = 1; optional int64 end_ns = 2; }
// Also the encoding of flight.GetSchemaCmd { string locator = 1; } when the range is empty.
inline std::string encodeGetFlightInfoCmd(const std::string& locator, const TimeRange& range = {}) {
  Writer cmd;
  cmd.bytesField(1, locator);
  if (range.start_ns.has_value() || range.end_ns.has_value()) {
    Writer bounds;
    if (range.start_ns.has_value()) {
      bounds.varintField(1, static_cast<uint64_t>(*range.start_ns));
    }
    if (range.end_ns.has_value()) {
      bounds.varintField(2, static_cast<uint64_t>(*range.end_ns));
    }
    cmd.bytesField(2, bounds.str());
  }
  return cmd.str();
}

// flight.ListFlightsCmd { uint32 limit = 1; oneof start { SequenceOrder order_by = 2; ... } }
// limit 0 (omitted) returns every sequence in one response; the server requires
// order_by or a cursor, so ask for SEQUENCE_ORDER_CREATED_AT (1), the Python
// SDK's default.
inline std::string encodeListAllSequencesCmd() {
  Writer cmd;
  cmd.varintField(2, 1);
  return cmd.str();
}

// requests.NotificationCreate { string locator = 1; string notification_type = 2; string msg = 3; }
inline std::string encodeNotificationCreate(
    const std::string& locator, const std::string& type, const std::string& message) {
  Writer cmd;
  cmd.bytesField(1, locator);
  cmd.bytesField(2, type);
  cmd.bytesField(3, message);
  return cmd.str();
}

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

// responses.ServerInfo { string version = 1; SemVerItem semver = 2; ServerConfig config = 3; }
// responses.SemVerItem { uint64 major = 1; uint64 minor = 2; uint64 patch = 3; string pre = 4; }
inline bool decodeServerInfo(std::string_view buf, ServerVersion& out) {
  Reader info(buf);
  while (info.next()) {
    if (info.field() == 1 && info.isBytes()) {
      out.version = std::string(info.bytes());
    } else if (info.field() == 2 && info.isBytes()) {
      Reader semver(info.bytes());
      while (semver.next()) {
        switch (semver.field()) {
          case 1:
            out.major = semver.u64();
            break;
          case 2:
            out.minor = semver.u64();
            break;
          case 3:
            out.patch = semver.u64();
            break;
          case 4:
            out.pre = std::string(semver.bytes());
            break;
          default:
            break;
        }
      }
      if (!semver.ok()) {
        return false;
      }
    }
  }
  return info.ok();
}

// time.TimestampRange -> [start_ns, end_ns]; absent bounds leave the outputs untouched.
inline bool decodeTimestampRange(std::string_view buf, int64_t& start_ns, int64_t& end_ns) {
  Reader range(buf);
  while (range.next()) {
    if (range.field() == 1 && range.isVarint()) {
      start_ns = range.i64();
    } else if (range.field() == 2 && range.isVarint()) {
      end_ns = range.i64();
    }
  }
  return range.ok();
}

// flight.TopicAppMetadataDataInfo {
//   time.TimestampRange interval = 1; uint64 total_row_count = 2;
//   uint64 total_bytes = 3; uint64 total_chunks_count = 4; }
inline bool decodeDataInfo(std::string_view buf, TopicInfo& out) {
  Reader data(buf);
  while (data.next()) {
    switch (data.field()) {
      case 1:
        if (!decodeTimestampRange(data.bytes(), out.min_ts_ns, out.max_ts_ns)) {
          return false;
        }
        break;
      case 3:
        out.total_size_bytes = data.i64();
        break;
      case 4:
        out.chunks_number = data.i64();
        break;
      default:
        break;
    }
  }
  return data.ok();
}

// flight.TopicAppMetadata {
//   int64 created_at_ns = 1; optional int64 completed_at_ns = 2; bool locked = 3;
//   string locator = 4; string ontology_tag = 5; core.Format serialization_format = 6;
//   bytes user_metadata = 7 (JSON); TopicAppMetadataDataInfo data_info = 8; ... }
inline bool decodeTopicAppMetadata(std::string_view buf, TopicInfo& out) {
  Reader topic(buf);
  while (topic.next()) {
    switch (topic.field()) {
      case 1:
        out.created_at_ns = topic.i64();
        break;
      case 2:
        out.completed_at_ns = topic.i64();
        break;
      case 3:
        out.locked = topic.u64() != 0;
        break;
      case 4:
        out.resource_locator = std::string(topic.bytes());
        break;
      case 5:
        out.ontology_tag = std::string(topic.bytes());
        break;
      case 7:
        out.user_metadata = userMetadataFromJson(topic.bytes());
        break;
      case 8:
        if (!decodeDataInfo(topic.bytes(), out)) {
          return false;
        }
        break;
      default:
        break;
    }
  }
  return topic.ok();
}

// flight.SessionAppMetadata {
//   string locator = 1; int64 created_at_ns = 2; optional int64 completed_at_ns = 3;
//   repeated string topics = 4; bool locked = 5; }
inline bool decodeSession(std::string_view buf, SessionInfo& out) {
  Reader session(buf);
  while (session.next()) {
    switch (session.field()) {
      case 1:
        out.locator = std::string(session.bytes());
        break;
      case 2:
        out.created_at_ns = session.i64();
        break;
      case 3:
        out.completed_at_ns = session.i64();
        break;
      case 4:
        out.topics.emplace_back(session.bytes());
        break;
      case 5:
        out.locked = session.u64() != 0;
        break;
      default:
        break;
    }
  }
  return session.ok();
}

// flight.SequenceAppMetadata {
//   int64 created_at_ns = 1; string locator = 2;
//   repeated SessionAppMetadata sessions = 3; bytes user_metadata = 4 (JSON); }
inline bool decodeSequenceAppMetadata(std::string_view buf, SequenceInfo& out) {
  Reader seq(buf);
  while (seq.next()) {
    switch (seq.field()) {
      case 1:
        out.created_at_ns = seq.i64();
        break;
      case 2:
        out.resource_locator = std::string(seq.bytes());
        break;
      case 3:
        if (!decodeSession(seq.bytes(), out.sessions.emplace_back())) {
          return false;
        }
        break;
      case 4:
        out.user_metadata = userMetadataFromJson(seq.bytes());
        break;
      default:
        break;
    }
  }
  return seq.ok();
}

}  // namespace mosaico::wire
