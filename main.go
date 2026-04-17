package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sergi/go-diff/diffmatchpatch"
	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
	"golang.org/x/sys/unix"
)

// --------------- Config -----------------------
var linkFieldsMap map[string]bool = map[string]bool{
	"hw_addr":        false,
	"perm_hw_addr":   false,
	"slave_type":     false,
	"parent_dev":     false,
	"group":          false,
	"vfs":            false,
	"net_ns_id":      false,
	"phys_switch_id": false,
	"oper_state":     false,
	"prot_info":      false,
	"encap_type":     false,
	"xdp":            false,
	"all_multi":      false,
	"multi":          false,
	"statistics":     false,
	"promisc":        false,
	"alt_names":      false,
	"alias":          false,
	"master_index":   false,
	"parent_index":   false,
	"mtu":            false,
	"tx_q_len":       false,
	"index":          false,
	"name":           true,
	"flags":          true,
	"type":           false,
}

var nssFlag *string = flag.String("nss", "host", "list of monitored network namespaces (comma separated), 'host' for current ns. Example: -ns host,data")
var linksFlag *string = flag.String("links", "", "list of monitored links ('all' for all links, no events by default). Example: -links eth0,eth1")
var listLinksFlag *bool = flag.Bool("list-links", true, "list existing links before updates, default: true")
var addrsFlag *string = flag.String("addrs", "", "list of addr masks (CIDR), comma separated ('all' for all events, no events by default). Example: -addrs 127.0.0.0/8,192.168.0.0/16")
var listAddrsFlag *bool = flag.Bool("list-addrs", true, "list existing addrs before updates, default: true")
var routesFlag *string = flag.String("routes", "", "list of route dest masks (CIDR), comma separated ('all' for all events). Example: -addrs 127.0.0.0/8,192.168.0.0/16")
var listRoutesFlag *bool = flag.Bool("list-routes", true, "list existing routes before updates, default: true")
var recvTimeoutFlag *int64 = flag.Int64("recv-timeout", 0, "netlink connection param, in seconds")
var chanSizeFlag *int = flag.Int("chan-size", 20, "optimization - increase for intensive scenarious, default: 20")
var formatFlag *string = flag.String("format", "human", "human|json, default: human")
var linkInfoFieldsFlag *string = flag.String("link-info-fields", "name,flags", strings.Join(mapKeys(linkFieldsMap), ","))
var showDiffFlag *bool = flag.Bool("show-diff", true, "colorize diff, default: true")
var skipEmptyDiffFlag *bool = flag.Bool("skip-empty-diff", true, "don't report events where changed fields are filtered, default: true")

// ----------------- Data types ----------------------
type AddrUpdate struct {
	LinkAddress string        `json:"link_address"`
	LinkIndex   int           `json:"link_index"`
	Flags       string        `json:"flags"`
	Scope       string        `json:"scope"`
	PreferedLft time.Duration `json:"prefered_lft"`
	ValidLft    time.Duration `json:"valid_lft"`
}

// --------------------- Main -------------------------
func main() {
	var err error
	flag.Parse()
	fmt.Println(strings.Split(*linksFlag, ","), strings.Split(*addrsFlag, ","), strings.Split(*routesFlag, ","))
	links := slices.DeleteFunc(strings.Split(*linksFlag, ","), func(s string) bool { return len(s) == 0 })
	addrs := slices.DeleteFunc(strings.Split(*addrsFlag, ","), func(s string) bool { return len(s) == 0 })
	routes := slices.DeleteFunc(strings.Split(*routesFlag, ","), func(s string) bool { return len(s) == 0 })

	if len(links)+len(addrs)+len(routes) == 0 {
		log.Println("watching nothing? add some flags (--help)")
		os.Exit(1)
	}
	for f := range strings.SplitSeq(*linkInfoFieldsFlag, ",") {
		linkFieldsMap[f] = true
	}

	var recvTimeout *unix.Timeval
	if recvTimeoutFlag != nil && *recvTimeoutFlag > 0 {
		recvTimeout = &unix.Timeval{Sec: *recvTimeoutFlag}
	}

	ctx, cancel := context.WithCancel(context.Background())
	nss := map[string]*netns.NsHandle{}
	for ns := range strings.SplitSeq(*nssFlag, ",") {
		var h netns.NsHandle
		if ns == "host" {
			h, err = netns.Get()
		} else {
			h, err = netns.GetFromName(ns)
		}
		if err != nil {
			panic(fmt.Errorf("on netns.Get(%s): %w", ns, err))
		}
		nss[ns] = &h
	}
	defer func() {
		for _, h := range nss {
			_ = h.Close()
		}
	}()
	defer cancel()

	linkEventCh := make(chan netlink.LinkUpdate, *chanSizeFlag)
	linkDoneCh := make(chan struct{})
	addrEventCh := make(chan netlink.AddrUpdate, *chanSizeFlag)
	addrDoneCh := make(chan struct{})
	routeEventCh := make(chan netlink.RouteUpdate, *chanSizeFlag)
	routeDoneCh := make(chan struct{})

	for ns, h := range nss {
		if len(links) > 0 {
			op := netlink.LinkSubscribeOptions{
				Namespace:      h,
				ListExisting:   *listLinksFlag,
				ReceiveTimeout: recvTimeout,
			}
			err = netlink.LinkSubscribeWithOptions(linkEventCh, linkDoneCh, op)
			if err != nil {
				panic(fmt.Errorf("on netlink.LinkSubscribeWithOptions(%s): %w", ns, err))
			}
			go linkEventPrintLoop(ctx, links, linkEventCh)
		}
		if len(addrs) > 0 {
			op := netlink.AddrSubscribeOptions{
				Namespace:      h,
				ListExisting:   *listAddrsFlag,
				ReceiveTimeout: recvTimeout,
			}
			err = netlink.AddrSubscribeWithOptions(addrEventCh, addrDoneCh, op)
			if err != nil {
				panic(fmt.Errorf("on netlink.AddrSubscribeWithOptions(%s): %w", ns, err))
			}
			go addrEventPrintLoop(ctx, addrs, addrEventCh)
		}
		if len(routes) > 0 {
			op := netlink.RouteSubscribeOptions{
				Namespace:      h,
				ListExisting:   *listRoutesFlag,
				ReceiveTimeout: recvTimeout,
			}
			err = netlink.RouteSubscribeWithOptions(routeEventCh, routeDoneCh, op)
			if err != nil {
				panic(fmt.Errorf("on netlink.RouteSubscribeWithOptions(%s): %w", ns, err))
			}
			go routeEventPrintLoop(ctx, routes, routeEventCh)
		}
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	select {
	case <-linkDoneCh:
		log.Println("netlink connection for links closed - terminating")
	case <-addrDoneCh:
		log.Println("netlink connection for addrs closed - terminating")
	case <-routeDoneCh:
		log.Println("netlink connection for routes closed - terminating")
	case <-sig:
		log.Println("received stop signal - terminating")
	}
}

// ------------------ Print Loops (event handlers)  ---------------------
func eventPrintLoop[T any](ctx context.Context, ch chan T, match func(T) string, format func(T) string) {
	cache := make(map[string]string, 1024)
	dmp := diffmatchpatch.New()
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			if k := match(ev); k != "" {
				v := format(ev)
				if *showDiffFlag {
					diff := dmp.DiffMain(cache[k], v, false)
					if len(diff) == 0 {
						continue
					}
					if len(diff) == 1 && diff[0].Type == diffmatchpatch.DiffEqual && *skipEmptyDiffFlag {
						continue
					}
					diffText := dmp.DiffPrettyText(diff)
					log.Println(diffText)
					cache[k] = v
				} else {
					log.Println(v)
				}
			}
		}
	}
}

func linkEventPrintLoop(ctx context.Context, filter []string, ch chan netlink.LinkUpdate) {
	log.Println("start watching links:", filter)

	var match func(l netlink.LinkUpdate) string
	if slices.Contains(filter, "all") {
		match = func(l netlink.LinkUpdate) string {
			return strconv.Itoa(int(l.Index))
		}
	} else {
		match = func(l netlink.LinkUpdate) string {
			if slices.Contains(filter, l.Attrs().Name) {
				return strconv.Itoa(int(l.Index))
			} else {
				return ""
			}
		}
	}
	eventPrintLoop(ctx, ch, match, formatLinksEvent)
}

func addrEventPrintLoop(ctx context.Context, filter []string, ch chan netlink.AddrUpdate) {
	log.Println("start watching addrs", filter)
	var match func(netlink.AddrUpdate) string
	if slices.Contains(filter, "all") {
		match = func(a netlink.AddrUpdate) string {
			return fmt.Sprintf("%d:%s", a.LinkIndex, a.LinkAddress)
		}
	} else {
		cidrs := []*net.IPNet{}
		for _, s := range filter {
			_, ipnet, err := net.ParseCIDR(s)
			if err != nil {
				panic(fmt.Errorf("on net.ParseCIDR(%s): %w", s, err))
			}
			cidrs = append(cidrs, ipnet)
		}

		match = func(a netlink.AddrUpdate) string {
			for _, c := range cidrs {
				if c.Contains(a.LinkAddress.IP) {
					return fmt.Sprintf("%d:%s", a.LinkIndex, a.LinkAddress)
				}
			}
			return ""
		}
	}
	scopeName := map[int]string{
		0:   "UNIVERSE",
		200: "SITE",
		253: "LINK",
		254: "HOST",
		255: "NOWHERE",
	}
	print := func(ev netlink.AddrUpdate) string {
		if !ev.NewAddr {
			return ""
		}
		ret := AddrUpdate{
			LinkAddress: ev.LinkAddress.String(),
			LinkIndex:   ev.LinkIndex,
			Flags:       formatAddrFlags(ev.Flags),
			Scope:       scopeName[ev.Scope],
			PreferedLft: time.Second * time.Duration(ev.PreferedLft),
			ValidLft:    time.Second * time.Duration(ev.ValidLft),
		}
		if *formatFlag == "json" {
			bs, err := json.Marshal(ret)
			if err != nil {
				log.Printf("ERROR: on json.Marshal addr %v: %s", ret, err)
				return ""
			}
			return string(bs)
		} else {
			return fmt.Sprintf("[A]%+v", ret)
		}
	}

	eventPrintLoop(ctx, ch, match, print)
}

func routeEventPrintLoop(ctx context.Context, filter []string, ch chan netlink.RouteUpdate) {
	log.Println("start watching routes:", filter)
	var match func(netlink.RouteUpdate) string
	if slices.Contains(filter, "all") {
		match = func(r netlink.RouteUpdate) string {
			return fmt.Sprintf("%s:%d", r.Dst.String(), r.LinkIndex)
		}
	} else {
		cidrs := []*net.IPNet{}
		for _, s := range filter {
			_, ipnet, err := net.ParseCIDR(s)
			if err != nil {
				panic(fmt.Errorf("on net.ParseCIDR(%s): %w", s, err))
			}
			cidrs = append(cidrs, ipnet)
		}

		match = func(r netlink.RouteUpdate) string {
			if r.Dst == nil {
				return ""
			}
			for _, c := range cidrs {
				if c.Contains(r.Dst.IP) {
					return fmt.Sprintf("%s:%d", r.Dst.String(), r.LinkIndex)
				}
			}
			return ""
		}
	}

	print := func(ev netlink.RouteUpdate) string {
		if ev.Type == unix.RTM_DELROUTE {
			return ""
		}
		return "[R]" + ev.String()
	}
	eventPrintLoop(ctx, ch, match, print)
}

// ------------------ Utils  ---------------------
func formatAddrFlags(in int) string {
	ret := []string{}
	if in&unix.IFA_F_SECONDARY != 0 {
		ret = append(ret, "secondary")
	}
	if in&unix.IFA_F_NODAD != 0 {
		ret = append(ret, "nodad")
	}
	if in&unix.IFA_F_OPTIMISTIC != 0 {
		ret = append(ret, "optimistic")
	}
	if in&unix.IFA_F_DADFAILED != 0 {
		ret = append(ret, "dadfailed")
	}
	if in&unix.IFA_F_HOMEADDRESS != 0 {
		ret = append(ret, "homeaddress")
	}
	if in&unix.IFA_F_DEPRECATED != 0 {
		ret = append(ret, "deprecated")
	}
	if in&unix.IFA_F_TENTATIVE != 0 {
		ret = append(ret, "tentative")
	}
	if in&unix.IFA_F_PERMANENT != 0 {
		ret = append(ret, "permanent")
	}
	if in&unix.IFA_F_MANAGETEMPADDR != 0 {
		ret = append(ret, "managetempaddr")
	}
	if in&unix.IFA_F_NOPREFIXROUTE != 0 {
		ret = append(ret, "noprefixroute")
	}
	if in&unix.IFA_F_MCAUTOJOIN != 0 {
		ret = append(ret, "mcautojoin")
	}
	if in&unix.IFA_F_STABLE_PRIVACY != 0 {
		ret = append(ret, "stable_privacy")
	}
	return strings.Join(ret, "|")
}

func mapKeys[K comparable, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func formatLinksEvent(ev netlink.LinkUpdate) string {
	if ev.Header.Type == 17 { // хз что это за константа
		return "" // но с этим кодом проходит удаление
	}
	ret := []string{}
	p := "%s"
	if *formatFlag == "json" {
		p = "%q"
	}

	if linkFieldsMap["index"] {
		ret = append(ret, fmt.Sprintf("index: %d", ev.Index))
	}
	if linkFieldsMap["mtu"] {
		ret = append(ret, fmt.Sprintf("mtu: %d", ev.Attrs().MTU))
	}
	if linkFieldsMap["tx_q_len"] {
		ret = append(ret, fmt.Sprintf("tx_q_len: %d", ev.Attrs().TxQLen))
	}
	if linkFieldsMap["name"] {
		ret = append(ret, fmt.Sprintf("name: "+p, ev.Attrs().Name))
	}
	if linkFieldsMap["type"] {
		ret = append(ret, fmt.Sprintf("type: %s", ev.Type()))
	}
	if linkFieldsMap["hw_addr"] {
		ret = append(ret, fmt.Sprintf("hw_addr: "+p, ev.Attrs().HardwareAddr.String()))
	}
	if linkFieldsMap["flags"] {
		ret = append(ret, fmt.Sprintf("flags: "+p, net.Flags(ev.Flags).String()))
	}
	if linkFieldsMap["parent_index"] {
		ret = append(ret, fmt.Sprintf("parent_index: %d", ev.Attrs().ParentIndex))
	}
	if linkFieldsMap["master_index"] {
		ret = append(ret, fmt.Sprintf("master_index: %d", ev.Attrs().MasterIndex))
	}
	if linkFieldsMap["alias"] {
		ret = append(ret, fmt.Sprintf("alias: "+p, ev.Attrs().Alias))
	}
	if linkFieldsMap["alt_names"] {
		ret = append(ret, fmt.Sprintf("alt_names: %v", ev.Attrs().AltNames))
	}
	if linkFieldsMap["statistics"] {
		ret = append(ret, fmt.Sprintf("statistics: "+p, formatStatistics(ev.Attrs().Statistics)))
	}
	if linkFieldsMap["promisc"] {
		ret = append(ret, fmt.Sprintf("promisc: %d", ev.Attrs().Promisc))
	}
	if linkFieldsMap["all_multi"] {
		ret = append(ret, fmt.Sprintf("all_multi: %d", ev.Attrs().Allmulti))
	}
	if linkFieldsMap["multi"] {
		ret = append(ret, fmt.Sprintf("multi: %d", ev.Attrs().Multi))
	}
	// 	if linkFieldsMap["xdp"]{
	// 	ret = append(ret, fmt.Sprintf( "xdp: %d", ev.Attrs().Xdp))
	// }

	if linkFieldsMap["encap_type"] {
		ret = append(ret, fmt.Sprintf("encap_type: "+p, ev.EncapType()))
	}

	// 	if linkFieldsMap["prot_info"]{
	// 	ret = append(ret, fmt.Sprintf( "prot_info: %d", ev.Attrs().Protinfo))
	// }

	if linkFieldsMap["oper_state"] {
		ret = append(ret, fmt.Sprintf("oper_state: "+p, ev.Attrs().OperState.String()))
	}
	if linkFieldsMap["phys_switch_id"] {
		ret = append(ret, fmt.Sprintf("phys_switch_id: %d", ev.Attrs().PhysSwitchID))
	}
	if linkFieldsMap["net_ns_id"] {
		ret = append(ret, fmt.Sprintf("net_ns_id: %d", ev.Attrs().NetNsID))
	}

	// if linkFieldsMap["vfs"]{
	// 	ret = append(ret, fmt.Sprintf( "vfs: %d, ", ev.Attrs().Vfs))
	// }

	if linkFieldsMap["group"] {
		ret = append(ret, fmt.Sprintf("group: %d", ev.Attrs().Group))
	}
	if linkFieldsMap["perm_hw_addr"] {
		ret = append(ret, fmt.Sprintf("perm_hw_addr: "+p, ev.Attrs().PermHWAddr.String()))
	}
	if linkFieldsMap["parent_dev"] {
		ret = append(ret, fmt.Sprintf("parent_dev: "+p, ev.Attrs().ParentDev))
	}
	if linkFieldsMap["slave_type"] {
		ret = append(ret, fmt.Sprintf("slave_type: "+p, ev.Attrs().Slave.SlaveType())) // TOOD
	}
	ret = slices.DeleteFunc(ret, func(s string) bool { return len(s) == 0 })
	return fmt.Sprintf("[L]{%s}", strings.Join(ret, ","))
}

func formatStatistics(s *netlink.LinkStatistics) string {
	if s == nil {
		return ""
	}
	b := &strings.Builder{}
	p := "%s"
	if *formatFlag == "json" {
		p = "%q"
	}
	fmt.Fprint(b, "{")

	fmt.Fprintf(b, p+": %d,", "RxPackets", s.RxPackets)
	fmt.Fprintf(b, p+": %d,", "TxPackets", s.TxPackets)
	fmt.Fprintf(b, p+": %d,", "RxBytes", s.RxBytes)
	fmt.Fprintf(b, p+": %d,", "TxBytes", s.TxBytes)
	fmt.Fprintf(b, p+": %d,", "RxErrors", s.RxErrors)
	fmt.Fprintf(b, p+": %d,", "TxErrors", s.TxErrors)
	fmt.Fprintf(b, p+": %d,", "RxDropped", s.RxDropped)
	fmt.Fprintf(b, p+": %d,", "TxDropped", s.TxDropped)
	fmt.Fprintf(b, p+": %d,", "Multicast", s.Multicast)
	fmt.Fprintf(b, p+": %d,", "Collisions", s.Collisions)
	fmt.Fprintf(b, p+": %d,", "RxLengthErrors", s.RxLengthErrors)
	fmt.Fprintf(b, p+": %d,", "RxOverErrors", s.RxOverErrors)
	fmt.Fprintf(b, p+": %d,", "RxCrcErrors", s.RxCrcErrors)
	fmt.Fprintf(b, p+": %d,", "RxFrameErrors", s.RxFrameErrors)
	fmt.Fprintf(b, p+": %d,", "RxFifoErrors", s.RxFifoErrors)
	fmt.Fprintf(b, p+": %d,", "RxMissedErrors", s.RxMissedErrors)
	fmt.Fprintf(b, p+": %d,", "TxAbortedErrors", s.TxAbortedErrors)
	fmt.Fprintf(b, p+": %d,", "TxCarrierErrors", s.TxCarrierErrors)
	fmt.Fprintf(b, p+": %d,", "TxFifoErrors", s.TxFifoErrors)
	fmt.Fprintf(b, p+": %d,", "TxHeartbeatErrors", s.TxHeartbeatErrors)
	fmt.Fprintf(b, p+": %d,", "TxWindowErrors", s.TxWindowErrors)
	fmt.Fprintf(b, p+": %d,", "RxCompressed", s.RxCompressed)
	fmt.Fprintf(b, p+": %d", "TxCompressed", s.TxCompressed)
	fmt.Fprint(b, "}")
	return b.String()
}
