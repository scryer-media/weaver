// SPDX-License-Identifier: GPL-3.0-or-later
// Reports what an Android app process may learn about the network: each
// /proc/net file Weaver's network code could read, getifaddrs(), and the
// rtnetlink dumps behind it. Output is one "key value" line per finding.
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <ifaddrs.h>
#include <linux/netlink.h>
#include <linux/rtnetlink.h>
#include <net/if.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static const char *proc_files[] = {
    "/proc/net/route", "/proc/net/ipv6_route", "/proc/net/if_inet6", "/proc/net/dev",
    "/proc/net/tcp", "/proc/net/tcp6", "/proc/net/udp", "/proc/net/udp6", "/proc/net/arp",
    "/proc/net/snmp", "/proc/net/netstat", "/proc/net/unix", "/proc/net/fib_trie",
    "/proc/self/net/route", "/proc/sys/net/ipv6/conf/all/disable_ipv6",
    "/proc/sys/net/ipv4/ip_local_port_range", "/proc/meminfo", "/proc/sys/vm/overcommit_memory",
    "/sys/fs/cgroup/memory.max", "/proc/self/mountinfo", "/sys/class/net", NULL,
};

static void probe_file(const char *path) {
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        printf("proc %s refused errno=%d (%s)\n", path, errno, strerror(errno));
        return;
    }
    char buf[4096];
    ssize_t n = read(fd, buf, sizeof buf);
    if (n < 0) printf("proc %s read-failed errno=%d (%s)\n", path, errno, strerror(errno));
    else {
        int lines = 0;
        for (ssize_t i = 0; i < n; i++) lines += buf[i] == '\n';
        printf("proc %s ok bytes=%zd lines>=%d\n", path, n, lines);
    }
    close(fd);
}

static void probe_netlink(int type, const char *name) {
    int fd = socket(AF_NETLINK, SOCK_RAW | SOCK_CLOEXEC, NETLINK_ROUTE);
    if (fd < 0) {
        printf("netlink %s socket-refused errno=%d (%s)\n", name, errno, strerror(errno));
        return;
    }
    struct sockaddr_nl local = {.nl_family = AF_NETLINK};
    if (bind(fd, (struct sockaddr *)&local, sizeof local) < 0)
        printf("netlink bind refused errno=%d (%s)\n", errno, strerror(errno));
    struct {
        struct nlmsghdr h;
        struct rtgenmsg g;
    } req = {.h = {.nlmsg_len = sizeof req, .nlmsg_type = type,
                   .nlmsg_flags = NLM_F_REQUEST | NLM_F_DUMP, .nlmsg_seq = 1},
             .g = {.rtgen_family = AF_UNSPEC}};
    if (send(fd, &req, sizeof req, 0) < 0) {
        printf("netlink %s send-refused errno=%d (%s)\n", name, errno, strerror(errno));
        close(fd);
        return;
    }
    char buf[16384];
    int messages = 0;
    for (;;) {
        ssize_t n = recv(fd, buf, sizeof buf, 0);
        if (n < 0) {
            printf("netlink %s recv-refused errno=%d (%s)\n", name, errno, strerror(errno));
            break;
        }
        int done = 0;
        for (struct nlmsghdr *h = (struct nlmsghdr *)buf; NLMSG_OK(h, (unsigned)n); h = NLMSG_NEXT(h, n)) {
            if (h->nlmsg_type == NLMSG_DONE) { done = 1; break; }
            if (h->nlmsg_type == NLMSG_ERROR) {
                struct nlmsgerr *e = NLMSG_DATA(h);
                printf("netlink %s error=%d (%s)\n", name, -e->error, strerror(-e->error));
                done = 2;
                break;
            }
            messages++;
        }
        if (done) {
            if (done == 1) printf("netlink %s ok messages=%d\n", name, messages);
            break;
        }
    }
    close(fd);
}

int main(void) {
    printf("uid %d\n", getuid());
    for (const char **p = proc_files; *p; p++) probe_file(*p);
    struct ifaddrs *list;
    if (getifaddrs(&list) < 0) {
        printf("getifaddrs failed errno=%d (%s)\n", errno, strerror(errno));
    } else {
        for (struct ifaddrs *i = list; i; i = i->ifa_next) {
            char addr[INET6_ADDRSTRLEN] = "-";
            int family = i->ifa_addr ? i->ifa_addr->sa_family : -1;
            if (family == AF_INET)
                inet_ntop(AF_INET, &((struct sockaddr_in *)i->ifa_addr)->sin_addr, addr, sizeof addr);
            else if (family == AF_INET6)
                inet_ntop(AF_INET6, &((struct sockaddr_in6 *)i->ifa_addr)->sin6_addr, addr, sizeof addr);
            printf("getifaddrs %s family=%d addr=%s flags=0x%x index=%u\n", i->ifa_name, family, addr,
                   i->ifa_flags, if_nametoindex(i->ifa_name));
        }
        freeifaddrs(list);
    }
    probe_netlink(RTM_GETLINK, "RTM_GETLINK");
    probe_netlink(RTM_GETADDR, "RTM_GETADDR");
    probe_netlink(RTM_GETROUTE, "RTM_GETROUTE");
    probe_netlink(RTM_GETNEIGH, "RTM_GETNEIGH");
    return 0;
}
