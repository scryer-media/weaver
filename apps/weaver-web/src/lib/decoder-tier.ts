// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The instruction set the decoder runs on, as the server names it. */
export type DecoderTier =
  | "AVX_512_VBMI_2"
  | "AVX_2"
  | "AVX"
  | "SSE_41"
  | "SSSE_3"
  | "SSE_2"
  | "NEON"
  | "SCALAR";
