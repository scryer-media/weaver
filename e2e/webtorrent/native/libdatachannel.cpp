// SPDX-License-Identifier: GPL-3.0-or-later
// Framed binary echo for peer.py --echo --echo-peer. Build on Linux
// with a local libdatachannel installation (tested with d4c176b).
// c++ -std=c++17 -pthread libdatachannel.cpp -ldatachannel -o datachannel-echo
#include <arpa/inet.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <rtc/rtc.h>

static std::promise<void> gathered;

static int check(int result) {
    if (result < 0) std::abort();
    return result;
}

static void echo(int dc) {
    check(rtcSetMessageCallback(dc, [](int channel, const char *data, int size, void *) {
        if (size < 0) std::abort();
        check(rtcSendMessage(channel, data, size));
    }));
}

static void remote(int pc, const char *role) {
    uint32_t size;
    char sdp[65537];
    if (std::fread(&size, sizeof(size), 1, stdin) != 1) std::abort();
    size = ntohl(size);
    if (!size || size >= sizeof(sdp) || std::fread(sdp, 1, size, stdin) != size)
        std::abort();
    sdp[size] = 0;
    check(rtcSetRemoteDescription(pc, sdp, role));
}

int main(int argc, char **argv) {
    if (argc != 2) return 1;
    const bool answering = std::strcmp(argv[1], "answer") == 0;
    if (!answering && std::strcmp(argv[1], "offer")) return 1;

    rtcInitLogger(RTC_LOG_WARNING, [](rtcLogLevel, const char *) {});
    rtcConfiguration cfg{};
    cfg.bindAddress = "127.0.0.1";
    const int pc = check(rtcCreatePeerConnection(&cfg));
    check(rtcSetGatheringStateChangeCallback(pc, [](int, rtcGatheringState state, void *) {
        if (state == RTC_GATHERING_COMPLETE) gathered.set_value();
    }));
    check(rtcSetDataChannelCallback(pc, [](int, int dc, void *) { echo(dc); }));
    if (answering) remote(pc, "offer");
    else echo(check(rtcCreateDataChannel(pc, "data")));

    gathered.get_future().get();
    char sdp[65537];
    check(rtcGetLocalDescription(pc, sdp, sizeof(sdp)));
    const auto length = std::strlen(sdp);
    const uint32_t size = htonl(static_cast<uint32_t>(length));
    if (std::fwrite(&size, sizeof(size), 1, stdout) != 1 ||
        std::fwrite(sdp, 1, length, stdout) != length || std::fflush(stdout))
        std::abort();

    if (!answering) remote(pc, "answer");
    while (std::getchar() != EOF) {}
    check(rtcDeletePeerConnection(pc));
    rtcCleanup();
}
