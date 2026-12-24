// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#pragma once

#include <stddef.h>
#include <stdint.h>
// Called on a server thread with one JSON object, UTF-8, not NUL-terminated.
typedef void (*weaver_host_message_fn)(void *context, const uint8_t *json, size_t len);
// Runs the server on `port` (0 for any free one) until it stops. Blocks.
// Returns 0 for a clean stop.
int32_t weaver_host_run(const char *config_path, uint16_t port, weaver_host_message_fn on_message, void *context);
// One JSON object from the app to the server.
void weaver_host_send(const uint8_t *json, size_t len);
// Asks the server to stop; weaver_host_run then returns.
void weaver_host_stop(void);
