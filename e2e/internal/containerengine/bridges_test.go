// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package containerengine

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestBridgeNameIsAValidInterfaceNameOfItsOwn(t *testing.T) {
	seen := map[string]string{}
	for _, project := range []string{
		"weaver-e2e-1796870043022425000-swarm-public-sqlite",
		"weaver-e2e-1796870043022425001-swarm-public-sqlite",
		"weaver-pgate-1796870043022425000-two-servers",
		"e2e",
		"",
	} {
		for _, network := range []string{"default", "swarm", "swarm-web", "egress-a", "egress-b"} {
			name := BridgeName(project, network)
			if len(name) == 0 || len(name) > 15 {
				t.Fatalf("%s/%s: bridge %q is %d characters, want 1 to 15", project, network, name, len(name))
			}
			for _, r := range name {
				if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9') {
					t.Fatalf("%s/%s: bridge %q holds %q", project, network, name, r)
				}
			}
			for _, taken := range []string{"podman", "docker", "br-", "virbr", "cni", "veth", "lo", "eth"} {
				if strings.HasPrefix(name, taken) {
					t.Fatalf("%s/%s: bridge %q starts with %q", project, network, name, taken)
				}
			}
			if again := BridgeName(project, network); again != name {
				t.Fatalf("%s/%s: bridge %q then %q", project, network, name, again)
			}
			key := project + "/" + network
			if other, ok := seen[name]; ok {
				t.Fatalf("%s and %s share bridge %q", other, key, name)
			}
			seen[name] = key
		}
	}
}

func TestComposeNetworkKeysReadsYAMLAndJSON(t *testing.T) {
	yaml := `services:
  a:
    networks:
      inner: {}
networks:
  # comment
  swarm:
    internal: true
  "swarm-web":
    ipam:
      config:
        - subnet: 198.18.53.0/24
volumes:
  data:
`
	got, err := ComposeNetworkKeys([]byte(yaml))
	if err != nil || !reflect.DeepEqual(got, []string{"swarm", "swarm-web"}) {
		t.Fatalf("YAML networks = %v, %v", got, err)
	}
	json := `{"networks": {"egress-b": {}, "default": {}, "egress-a": {}}, "services": {"weaver": {"networks": {"x": {}}}}}`
	got, err = ComposeNetworkKeys([]byte(json))
	if err != nil || !reflect.DeepEqual(got, []string{"default", "egress-a", "egress-b"}) {
		t.Fatalf("JSON networks = %v, %v", got, err)
	}
	if got, err := ComposeNetworkKeys([]byte("services:\n  a:\n    image: x\n")); err != nil || len(got) != 0 {
		t.Fatalf("a file without networks = %v, %v", got, err)
	}
}

func TestPodmanComposeCommandsNameEveryNetworksBridge(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "docker-compose.yml")
	extra := filepath.Join(dir, "docker-compose.extra.yml")
	override := filepath.Join(dir, "override.json")
	for path, body := range map[string]string{
		base:     "services:\n  weaver:\n    image: w\n",
		extra:    "networks:\n  swarm:\n    internal: true\n",
		override: `{"networks": {"default": {"ipam": {}}, "egress-a": {}}}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	bridgeDir := filepath.Join(dir, "bridges")
	engine := &Engine{Kind: Podman, Binary: "podman", bridgeDir: bridgeDir}
	engine.SetComposeFiles(base, filepath.Join(dir, "overlay.yml"))
	env := map[string]string{"COMPOSE_FILE": base + string(os.PathListSeparator) + extra + string(os.PathListSeparator) + override}
	getenv := func(key string) string { return env[key] }

	got := engine.withNetworkBridges(engine.composeArgs([]string{"compose", "-p", "proj", "up", "-d"}, getenv), getenv)
	bridgeFile := lastComposeFile(t, got)
	if !strings.HasPrefix(bridgeFile, bridgeDir+string(os.PathSeparator)) {
		t.Fatalf("bridge file %s is outside %s", bridgeFile, bridgeDir)
	}
	want := []string{"compose", "-p", "proj", "-f", base, "-f", extra, "-f", override, "-f", filepath.Join(dir, "overlay.yml"), "-f", bridgeFile, "up", "-d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	body, err := os.ReadFile(bridgeFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, network := range []string{"default", "swarm", "egress-a"} {
		line := "      com.docker.network.bridge.name: \"" + BridgeName("proj", network) + "\""
		if !strings.Contains(string(body), "  \""+network+"\":\n    driver_opts:\n"+line+"\n") {
			t.Fatalf("bridge file lacks %s:\n%s", network, body)
		}
	}
	if keys, _ := ComposeNetworkKeys(body); !reflect.DeepEqual(keys, []string{"default", "egress-a", "swarm"}) {
		t.Fatalf("bridge file names %v", keys)
	}

	// The same project and files give the same file; another project
	// another one.
	again := engine.withNetworkBridges(engine.composeArgs([]string{"compose", "-p", "proj", "down"}, getenv), getenv)
	if lastComposeFile(t, again) != bridgeFile {
		t.Fatalf("down named %s, up %s", lastComposeFile(t, again), bridgeFile)
	}
	other := engine.withNetworkBridges(engine.composeArgs([]string{"compose", "--project-name=other", "ps"}, getenv), getenv)
	if lastComposeFile(t, other) == bridgeFile {
		t.Fatal("two projects share a bridge file")
	}

	// Without an overlay or COMPOSE_FILE the default file is made explicit,
	// and named files stay as they are.
	plain := &Engine{Kind: Podman, Binary: "podman", bridgeDir: bridgeDir}
	plain.SetComposeFiles(base, "")
	none := func(string) string { return "" }
	got = plain.withNetworkBridges([]string{"compose", "-p", "proj", "ps"}, none)
	if want := []string{"compose", "-p", "proj", "-f", base, "-f", lastComposeFile(t, got), "ps"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("default file: got %v, want %v", got, want)
	}
	got = plain.withNetworkBridges([]string{"compose", "-p", "proj", "-f", extra, "up"}, none)
	if want := []string{"compose", "-p", "proj", "-f", extra, "-f", lastComposeFile(t, got), "up"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("named file: got %v, want %v", got, want)
	}

	// No known file: Compose's own lookup is left alone.
	unknown := &Engine{Kind: Podman, Binary: "podman", bridgeDir: bridgeDir}
	if got := unknown.withNetworkBridges([]string{"compose", "-p", "proj", "up"}, none); !reflect.DeepEqual(got, []string{"compose", "-p", "proj", "up"}) {
		t.Fatalf("no file: %v", got)
	}

	// Docker names its bridges br-<id>, a name never reused; its command
	// lines do not change.
	docker := &Engine{Kind: Docker, Binary: "docker", bridgeDir: bridgeDir}
	docker.SetComposeFiles(base, "")
	args := []string{"compose", "-p", "proj", "up", "-d"}
	if got := docker.Args(args...); !reflect.DeepEqual(got, args) {
		t.Fatalf("docker args = %v", got)
	}
}

func TestComposeProjectNameFallsBackAsComposeDoes(t *testing.T) {
	none := func(string) string { return "" }
	if got := composeProjectName([]string{"compose", "-p", "a"}, none, nil); got != "a" {
		t.Fatalf("-p: %q", got)
	}
	if got := composeProjectName([]string{"compose"}, func(string) string { return "from-env" }, nil); got != "from-env" {
		t.Fatalf("COMPOSE_PROJECT_NAME: %q", got)
	}
	if got := composeProjectName([]string{"compose"}, none, []string{"/x/My E2E.dir/docker-compose.yml"}); got != "mye2edir" {
		t.Fatalf("directory: %q", got)
	}
}

func lastComposeFile(t *testing.T, args []string) string {
	t.Helper()
	last := ""
	for index := 0; index+1 < len(args); index++ {
		if args[index] == "-f" {
			last = args[index+1]
		}
	}
	if last == "" {
		t.Fatalf("no -f in %v", args)
	}
	return last
}
