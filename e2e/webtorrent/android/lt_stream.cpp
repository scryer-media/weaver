// SPDX-License-Identifier: GPL-3.0-or-later
// Android reference peer. Compile with the NDK in C++20 release mode,
// using WebTorrent-enabled libtorrent 2.1 headers and static library.
// Alternatively link its rtc_stream.cpp, error_code.cpp and string_util.cpp
// with -ffunction-sections -Wl,--gc-sections. Link usage.o, libdatachannel
// from libtorrent's pinned submodule, libjuice, usrsctp, OpenSSL and liblog.
// Use matching headers and defines, including TORRENT_USE_RTC=1, RTC_STATIC,
// RTC_ENABLE_MEDIA=0 and RTC_ENABLE_WEBSOCKET=0 for a data-only build.
#include "libtorrent/aux_/rtc_stream.hpp"
#include <array>
#include <boost/asio.hpp>
#include <cstdlib>
#include <cstring>
#include <future>
#include <iostream>
#include <rtc/rtc.hpp>
#include <string>
extern "C" void begin_sample(int);
extern "C" void end_sample(int);
int main(int argc, char **argv) {
  if (argc != 2)
    return 2;
  std::string mode(argv[1]);
  if (mode != "download" && mode != "upload" && mode != "idle")
    return 2;
  rtc::Configuration cfg;
  cfg.bindAddress = "127.0.0.1";
  auto p = std::make_shared<rtc::PeerConnection>(cfg);
  std::promise<void> gathered;
  std::promise<std::shared_ptr<rtc::DataChannel>> received;
  p->onGatheringStateChange([&](auto state) {
    if (state == rtc::PeerConnection::GatheringState::Complete)
      gathered.set_value();
  });
  p->onDataChannel([&](auto dc) { received.set_value(dc); });
  uint32_t n = 0;
  if (!std::cin.read((char *)&n, 4) || n > 65536)
    return 2;
  std::string offer(n, ' ');
  if (!std::cin.read(offer.data(), n))
    return 2;
  rtc::Description description(offer, "offer");
  auto candidates = description.candidates();
  if (candidates.size() != 1 ||
      !candidates.front().resolve(rtc::Candidate::ResolveMode::Simple) ||
      candidates.front().address() != "127.0.0.1")
    return 2;
  p->setRemoteDescription(description);
  gathered.get_future().get();
  auto answer = std::string(*p->localDescription());
  n = answer.size();
  std::cout.write((char *)&n, 4).write(answer.data(), n).flush();
  auto dc = received.get_future().get();
  libtorrent::io_context io;
  auto guard = boost::asio::make_work_guard(io);
  libtorrent::aux::rtc_stream stream(io, {p, dc});
  auto move_bytes = [&](bool send, char *buf, size_t size) {
    while (size) {
      size_t done = 0;
      auto cb = [&](libtorrent::error_code ec, size_t transferred) {
        if (ec || !transferred) {
          std::cerr << "closed " << ec.message() << "\n";
          std::exit(3);
        }
        done = transferred;
      };
      auto b = boost::asio::buffer(buf, size);
      if (send)
        stream.async_write_some(b, cb);
      else
        stream.async_read_some(b, cb);
      while (!done)
        io.run_one();
      buf += done;
      size -= done;
    }
  };
  auto signal = [&](bool send, char expected) {
    char data = expected;
    move_bytes(send, &data, 1);
    if (data != expected)
      std::exit(4);
  };
  std::array<char, 16384> block{}, check{};
  for (size_t i = 0; i < block.size(); ++i)
    block[i] = char(i % 251);
  signal(true, 'R');
  if (std::cin.get() != 'S')
    return 6;
  begin_sample(mode == "idle");
  if (mode != "idle") {
    for (uint32_t i = 0; i < 4096; i++) {
      std::memcpy(block.data(), &i, sizeof(i));
      if (mode == "download") {
        move_bytes(true, block.data(), block.size());
        continue;
      }
      move_bytes(false, check.data(), check.size());
      if (check != block)
        return 5;
    }
    if (mode == "download")
      signal(false, 'D');
  } else if (std::cin.get() != 'I')
    return 6;
  end_sample(1);
  signal(true, 'A');
  std::cin.get();
  return 0;
}
