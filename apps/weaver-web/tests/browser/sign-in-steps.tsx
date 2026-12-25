// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router";
import { Client, Provider, type OperationResult } from "urql";
import { fromValue, make, mergeMap, pipe } from "wonka";
import { startAndroidBridge } from "@/lib/android-bridge";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { recheckLoginRequired } from "@/lib/login-required";
import LoginPage from "@/next/pages/LoginPage";
import { SecurityPanel } from "@/next/pages/settings/panels/SecurityPanel";
import { SettingsShellProvider } from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import "@/next/fonts.css";
import "@/next/theme.css";

// The sign-in page, or with `page=security` the Security settings. The test
// answers the sign-in routes; the settings operations are answered here.
const params = new URLSearchParams(location.search);
startAndroidBridge();

/** Every mutation, in order, with what it was sent. */
const sent: { name: string; variables: Record<string, unknown> }[] = [];
Object.assign(window, { signInFixture: { sent } });

// `access=trusted` is a server whose sign-in is skipped on its trusted networks.
const trustedAccess = params.get("access") === "trusted";
const networkAccess = {
  authenticatedAccess: !trustedAccess,
  legacyCompatibility: false,
  trustedNetworks: [],
  trustedProxies: [],
  trustedNetworksSource: "default",
  proxiesSource: "default",
  editable: true,
  envPinned: false,
  proxiesEditable: true,
  proxiesEnvPinned: false,
  rememberedPolicyValid: true,
  currentClient: {
    available: true,
    peer: "127.0.0.1",
    resolvedClient: "127.0.0.1",
    forwardingHeadersIgnored: false,
  },
  bindAddress: {
    address: "0.0.0.0:9090",
    storedAddress: null,
    source: "default",
    editable: true,
    exposedWithoutLogin: false,
    restartRequired: false,
    bindFallback: null,
  },
};

const codes: { enabledAt: number | null; recoveryCodesLeft: number } = {
  enabledAt: null,
  recoveryCodesLeft: 0,
};
let made = 0;
const recoveryCodes = () => {
  made += 1;
  codes.recoveryCodesLeft = 10;
  return Array.from({ length: 10 }, (_, i) => `set${made}-code-${i}`);
};
let passkeys: {
  id: number;
  name: string;
  host: string;
  addedAt: number;
  lastUsedAt: number | null;
}[] = [];

class Refusal {
  code: string;
  constructor(code: string) {
    this.code = code;
  }
}

function answer(name: string, variables: Record<string, unknown>): unknown {
  switch (name) {
    case "NetworkAccess":
      return { networkAccess };
    case "AccessPolicy":
      return {
        accessPolicy: {
          mode: "login_except_local",
          trustedNetworks: ["192.168.1.0/24"],
          editable: true,
          envPinned: false,
        },
      };
    case "HttpBindAddress":
      return { httpBindAddress: networkAccess.bindAddress };
    case "LoginStatus":
      return { adminLoginStatus: { enabled: true, username: "admin" } };
    case "OidcSettings":
      return { oidcSettings: { provider: null } };
    case "OauthConnectedApps":
      return { oauthConnectedApps: [] };
    case "ApiKeys":
      return { apiKeys: [] };
    case "OneTimeCodeStatus":
      return { oneTimeCodeStatus: { ...codes } };
    case "StartOneTimeCodes":
      return {
        startOneTimeCodes: {
          secret: "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
          authenticatorUrl:
            "otpauth://totp/Weaver:admin?secret=JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&issuer=Weaver&algorithm=SHA1&digits=6&period=30",
        },
      };
    case "ConfirmOneTimeCodes":
      if (variables.code !== "123456") {
        return new Refusal("ONE_TIME_CODE_INVALID");
      }
      codes.enabledAt = 1_767_225_600_000;
      return { confirmOneTimeCodes: recoveryCodes() };
    case "RegenerateRecoveryCodes":
      return { regenerateRecoveryCodes: recoveryCodes() };
    case "TurnOffOneTimeCodes":
      codes.enabledAt = null;
      codes.recoveryCodesLeft = 0;
      return { turnOffOneTimeCodes: true };
    case "Passkeys":
      return {
        passkeysAvailable: params.get("available") !== "0",
        passkeys: [...passkeys],
      };
    case "StartPasskeyRegistration":
      return {
        startPasskeyRegistration: {
          ceremony: "registration-1",
          options: {
            publicKey: {
              rp: { id: "localhost", name: "Weaver" },
              user: { id: "AAECAwQFBgc", name: "admin", displayName: "admin" },
              challenge: "cmVnaXN0cmF0aW9uLWNoYWxsZW5nZQ",
              pubKeyCredParams: [{ type: "public-key", alg: -7 }],
              excludeCredentials: params.has("exclude")
                ? [{ type: "public-key", id: params.get("exclude") }]
                : [],
              authenticatorSelection: {
                residentKey: "required",
                requireResidentKey: true,
                userVerification: "required",
              },
            },
          },
        },
      };
    case "FinishPasskeyRegistration": {
      const passkey = {
        id: 7,
        name: String(variables.name),
        host: "localhost",
        addedAt: 1_767_225_600_000,
        lastUsedAt: null,
      };
      passkeys = [passkey];
      return { finishPasskeyRegistration: passkey };
    }
    case "RenamePasskey":
      passkeys = passkeys.map((entry) => ({
        ...entry,
        name: String(variables.name),
      }));
      return { renamePasskey: passkeys[0] };
    case "RemovePasskey":
      passkeys = [];
      return { removePasskey: true };
    default:
      return {};
  }
}

const client = new Client({
  url: "http://fixture.invalid/graphql",
  exchanges: [
    () => (operations) =>
      pipe(
        operations,
        mergeMap((operation) => {
          const definition = operation.query.definitions.find(
            (entry) => entry.kind === "OperationDefinition",
          );
          const name =
            definition?.kind === "OperationDefinition"
              ? (definition.name?.value ?? "")
              : "";
          if (operation.kind === "teardown")
            return make<OperationResult>((observer) => {
              observer.complete();
              return () => {};
            });
          const variables = (operation.variables ?? {}) as Record<
            string,
            unknown
          >;
          if (operation.kind === "mutation") sent.push({ name, variables });
          const data = answer(name, variables);
          const result =
            data instanceof Refusal
              ? {
                  data: undefined,
                  error: Object.assign(new Error(data.code), {
                    graphQLErrors: [
                      { message: data.code, extensions: { code: data.code } },
                    ],
                  }),
                }
              : { data };
          return fromValue({
            operation,
            ...result,
            stale: false,
            hasNext: false,
          } as OperationResult);
        }),
      ),
  ],
});

const page =
  params.get("page") === "security" ? (
    <SettingsShellProvider
      search=""
      actionsRef={{ current: null }}
      setFlags={() => {}}
      registry={new SearchRegistry()}
      controlsHost={document.getElementById("controls")}
    >
      <SecurityPanel />
    </SettingsShellProvider>
  ) : (
    <LoginPage />
  );
if (params.get("page") !== "security") await recheckLoginRequired();

createRoot(document.getElementById("root")!).render(
  <Provider value={client}>
    <TranslateContext.Provider
      value={{
        t: (key, values) =>
          Object.entries(values ?? {}).reduce(
            (text, [name, value]) =>
              text.replaceAll(`{{${name}}}`, String(value)),
            en[key] ?? key,
          ),
        uiLanguage: "eng",
        selectedLanguage: { code: "eng", label: "English" },
        setLanguagePreference: () => {},
      }}
    >
      <MemoryRouter>{page}</MemoryRouter>
    </TranslateContext.Provider>
  </Provider>,
);
