// SPDX-License-Identifier: GPL-3.0-or-later
// Shared single-file peer for browser automation. The runner sets cfg
// and supplies verified() and closedChannel() before opening the channel.
window.pc = new RTCPeerConnection(window.iceOptions || { iceServers: [] });
pc.onicegatheringstatechange = () => console.log(pc.iceGatheringState);
pc.oniceconnectionstatechange = () => console.log(pc.iceConnectionState);
pc.onicecandidateerror = (e) =>
  console.log("ice message", e.errorCode, e.errorText);
window.echo = (dc) => {
  window.dc = dc;
  dc.binaryType = "arraybuffer";
  if (cfg.echo) {
    dc.onmessage = (event) => dc.send(event.data);
    dc.onclose = () => window.closedChannel();
    return;
  }
  const hex = (h) =>
    Uint8Array.from(h.match(/../g), (x) => parseInt(x, 16));
  const word = (n) => new Uint8Array([n >>> 24, n >>> 16, n >>> 8, n]);
  const cat = (...a) => {
    const v = new Uint8Array(a.reduce((n, b) => n + b.length, 0));
    let i = 0;
    for (const b of a) {
      v.set(b, i);
      i += b.length;
    }
    return v;
  };
  const read = (buf, i) =>
    new DataView(buf.buffer, buf.byteOffset, buf.length).getUint32(i);
  const enc = (s) => new TextEncoder().encode(s);
  const send = (...arr) => {
    const bytes = cat(...arr);
    for (let i = 0; i < bytes.length; i += 16384)
      dc.send(bytes.slice(i, i + 16384));
  };
  const frame = (id, ...args) => {
    const payload = cat([id], ...args);
    send(word(payload.length), payload);
  };
  const block = 16384,
    count = Math.ceil(cfg.size / block);
  let buf = new Uint8Array(),
    greet = false,
    open = false,
    choked = true,
    received = 0;
  const got = new Set(),
    pending = new Set(),
    available = new Set();
  function add(i) {
    if (i >= count) throw Error("bad have");
    if (!pending.has(i) && !got.has(i)) available.add(i);
  }
  function begin() {
    if (open) return;
    open = true;
    console.log("begin", cfg.seed);
    send(
      [19],
      enc("BitTorrent protocol"),
      new Uint8Array(8),
      hex(cfg.hash),
      enc("-WW0100-abcdefghijkl"),
    );
    const bits = new Uint8Array(Math.ceil(count / 8));
    if (!cfg.seed)
      for (let i = 0; i < count; i++) bits[i >> 3] |= 128 >> (i % 8);
    frame(5, bits);
    frame(cfg.seed ? 2 : 1);
  }
  function request() {
    for (const i of available) {
      if (choked || pending.size >= 6) break;
      frame(
        6,
        word(i),
        word(0),
        word(Math.min(block, cfg.size - i * block)),
      );
      pending.add(i);
      available.delete(i);
    }
  }
  dc.onclose = () => {
    if (received !== cfg.size) window.closedChannel();
  };
  dc.onerror = (e) =>
    console.log("dc error", e.error?.errorDetail, e.error?.sctpCauseCode);
  dc.onopen = begin;
  if (dc.readyState === "open") begin();
  dc.onmessage = (event) => {
    buf = cat(buf, new Uint8Array(event.data));
    if (!greet) {
      if (buf.length < 68) return;
      if (!hex(cfg.hash).every((x, i) => x === buf[28 + i]))
        throw Error("wrong hash");
      if (!hex(cfg.peer).every((x, i) => x === buf[48 + i]))
        throw Error("peer id changed between signalling and greeting");
      if (new TextDecoder().decode(buf.slice(48, 51)) !== "-WV")
        throw Error("expected Weaver's native peer id");
      greet = true;
      buf = buf.slice(68);
    }
    while (buf.length >= 4) {
      const n = read(buf, 0);
      if (n > 1024 * 1024) throw Error("bad frame");
      if (buf.length < n + 4) return;
      const p = buf.slice(4, 4 + n);
      buf = buf.slice(4 + n);
      if (!n) continue;
      if (cfg.seed) {
        if (p[0] === 0 || p[0] === 1) choked = p[0] === 0;
        if (p[0] === 4) add(read(p, 1));
        if (p[0] === 5)
          for (let i = 0; i < count; i++)
            if (p[1 + (i >> 3)] & (128 >> (i % 8))) add(i);
        request();
      }
      if (p[0] === 6 && !cfg.seed) {
        const idx = read(p, 1),
          offset = read(p, 5),
          len = read(p, 9);
        const at = idx * block + offset;
        if (len > block || at + len > cfg.size) throw Error("bad request");
        const out = new Uint8Array(len);
        for (let i = 0; i < len; i++) out[i] = (at + i) % 251;
        frame(7, word(idx), word(offset), out);
      }
      if (p[0] === 7 && cfg.seed) {
        const idx = read(p, 1),
          start = idx * block;
        if (
          !pending.delete(idx) ||
          got.has(idx) ||
          read(p, 5) !== 0 ||
          p.length !== 9 + Math.min(block, cfg.size - start)
        )
          throw Error("bad piece");
        for (let i = 9; i < p.length; i++)
          if (p[i] !== (start + i - 9) % 251) throw Error("corrupt");
        received += p.length - 9;
        got.add(idx);
        frame(4, word(idx));
        request();
        if (received === cfg.size) window.verified();
      }
    }
  };
};
pc.ondatachannel = (e) => echo(e.channel);
