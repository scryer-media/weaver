// SPDX-License-Identifier: GPL-3.0-or-later
// Talks to the app's WebView over the DevTools protocol (debuggable builds
// only, through "adb forward tcp:<port> localabstract:webview_devtools_remote_<pid>").
//
//   node cdp.mjs <port> eval '<expression>'      print the JSON value of the expression
//   node cdp.mjs <port> wait '<expression>'      re-evaluate on every DOM change or
//                                                network answer until it is truthy, print it
//   node cdp.mjs <port> url                      print the page URL
//
// Expressions run in the page and may be async. "wait" re-checks on page
// events (DOM mutation, network response, navigation), never on a timer.
const [port, command, expression = ""] = process.argv.slice(2);

const targets = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
const page = targets.find(target => target.type === "page" && /^https?:\/\/127\./.test(target.url)) ?? targets[0];
if (!page) {
  console.error("no WebView page");
  process.exit(2);
}
if (command === "url") {
  console.log(page.url);
  process.exit(0);
}

const socket = new WebSocket(page.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  socket.onopen = resolve;
  socket.onerror = reject;
});
let next = 0;
const pending = new Map();
const listeners = new Set();
socket.onmessage = message => {
  const data = JSON.parse(message.data);
  if (data.id && pending.has(data.id)) {
    pending.get(data.id)(data);
    pending.delete(data.id);
  } else if (data.method) {
    for (const listener of listeners) listener(data);
  }
};
function send(method, params = {}) {
  const id = ++next;
  socket.send(JSON.stringify({ id, method, params }));
  return new Promise(resolve => pending.set(id, resolve));
}
async function evaluate() {
  const reply = await send("Runtime.evaluate", {
    expression: `(async () => (${expression}))()`,
    awaitPromise: true,
    returnByValue: true,
  });
  if (reply.result?.exceptionDetails) {
    return { error: reply.result.exceptionDetails.exception?.description ?? reply.result.exceptionDetails.text };
  }
  return { value: reply.result?.result?.value };
}

if (command === "eval") {
  const result = await evaluate();
  if (result.error) {
    console.error(result.error);
    process.exit(1);
  }
  console.log(JSON.stringify(result.value ?? null));
  process.exit(0);
}

if (command === "wait") {
  // A page-side observer posts a binding call on every DOM mutation; network
  // answers and navigations come from the protocol itself.
  await send("Runtime.enable");
  await send("Network.enable");
  await send("Page.enable");
  await send("Runtime.addBinding", { name: "__weaverTestChanged" });
  const install = `(() => {
    if (window.__weaverTestObserver) return;
    window.__weaverTestObserver = new MutationObserver(() => window.__weaverTestChanged?.("dom"));
    window.__weaverTestObserver.observe(document, { subtree: true, childList: true, attributes: true, characterData: true });
  })()`;
  await send("Runtime.evaluate", { expression: install });
  let checking = false;
  let again = false;
  const check = async () => {
    if (checking) {
      again = true;
      return;
    }
    checking = true;
    do {
      again = false;
      const result = await evaluate();
      if (!result.error && result.value) {
        console.log(JSON.stringify(result.value));
        process.exit(0);
      }
    } while (again);
    checking = false;
  };
  listeners.add(event => {
    if (event.method === "Page.loadEventFired" || event.method === "Page.frameNavigated") {
      send("Runtime.evaluate", { expression: install }).then(check);
    } else if (
      event.method === "Runtime.bindingCalled" ||
      event.method === "Network.loadingFinished" ||
      event.method === "Network.webSocketFrameReceived"
    ) {
      check();
    }
  });
  await check();
} else {
  console.error(`unknown command ${command}`);
  process.exit(2);
}
