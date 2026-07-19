package listener

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"

	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/http"
	"github.com/metacubex/mihomo/listener/mixed"
	"github.com/metacubex/mihomo/listener/redir"
	"github.com/metacubex/mihomo/listener/sing_shadowsocks"
	"github.com/metacubex/mihomo/listener/sing_tun"
	"github.com/metacubex/mihomo/listener/sing_vmess"
	"github.com/metacubex/mihomo/listener/socks"
	"github.com/metacubex/mihomo/listener/tproxy"
	"github.com/metacubex/mihomo/listener/tuic"
	LT "github.com/metacubex/mihomo/listener/tunnel"
	"github.com/metacubex/mihomo/log"

	"github.com/samber/lo"
)

var (
	allowLan    = false
	bindAddress = "*"

	socksListener       *socks.Listener
	socksUDPListener    *socks.UDPListener
	httpListener        *http.Listener
	redirListener       *redir.Listener
	redirUDPListener    *tproxy.UDPListener
	tproxyListener      *tproxy.Listener
	tproxyUDPListener   *tproxy.UDPListener
	mixedListener       *mixed.Listener
	mixedUDPLister      *socks.UDPListener
	tunnelTCPListeners  = map[string]*LT.Listener{}
	tunnelUDPListeners  = map[string]*LT.PacketConn{}
	inboundListeners    = map[string]C.InboundListener{}
	tunLister           *sing_tun.Listener
	shadowSocksListener C.MultiAddrListener
	vmessListener       *sing_vmess.Listener
	tuicListener        *tuic.Listener

	// lock for recreate function
	socksMux   sync.Mutex
	httpMux    sync.Mutex
	redirMux   sync.Mutex
	tproxyMux  sync.Mutex
	mixedMux   sync.Mutex
	tunnelMux  sync.Mutex
	inboundMux sync.Mutex
	tunMux     sync.Mutex
	ssMux      sync.Mutex
	vmessMux   sync.Mutex
	tuicMux    sync.Mutex
	configMux  sync.RWMutex
	legacyMux  sync.Mutex

	LastTunConf  LC.Tun
	LastTuicConf LC.TuicServer
)

type Ports struct {
	Port              int    `json:"port"`
	SocksPort         int    `json:"socks-port"`
	RedirPort         int    `json:"redir-port"`
	TProxyPort        int    `json:"tproxy-port"`
	MixedPort         int    `json:"mixed-port"`
	ShadowSocksConfig string `json:"ss-config"`
	VmessConfig       string `json:"vmess-config"`
}

func GetTunConf() LC.Tun {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return getTunConf()
}

func getTunConf() LC.Tun {
	tunMux.Lock()
	defer tunMux.Unlock()
	if tunLister == nil {
		return LastTunConf
	}
	return tunLister.Config()
}

func GetTuicConf() LC.TuicServer {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return getTuicConf()
}

func getTuicConf() LC.TuicServer {
	tuicMux.Lock()
	defer tuicMux.Unlock()
	if tuicListener == nil {
		return LC.TuicServer{Enable: false}
	}
	return tuicListener.Config()
}

func AllowLan() bool {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return allowLanValue()
}

func allowLanValue() bool {
	configMux.RLock()
	defer configMux.RUnlock()
	return allowLan
}

func BindAddress() string {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return bindAddressValue()
}

func bindAddressValue() string {
	configMux.RLock()
	defer configMux.RUnlock()
	return bindAddress
}

func SetAllowLan(al bool) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	setAllowLan(al)
}

func setAllowLan(al bool) {
	configMux.Lock()
	defer configMux.Unlock()
	allowLan = al
}

func SetBindAddress(host string) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	setBindAddress(host)
}

func setBindAddress(host string) {
	configMux.Lock()
	defer configMux.Unlock()
	bindAddress = host
}

func currentAddress(port int) string {
	configMux.RLock()
	defer configMux.RUnlock()
	return genAddr(bindAddress, port, allowLan)
}

func ReCreateHTTP(port int, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateHTTP(port, tunnel); err != nil {
		log.Errorln("Start HTTP server error: %s", err.Error())
	}
}

func reCreateHTTP(port int, tunnel C.Tunnel) error {
	httpMux.Lock()
	defer httpMux.Unlock()

	addr := currentAddress(port)

	if httpListener != nil {
		if httpListener.RawAddress() == addr {
			return nil
		}
	}

	if portIsZero(addr) {
		if httpListener == nil {
			return nil
		}
		err := httpListener.Close()
		httpListener = nil
		return err
	}

	oldListener := httpListener
	if err := replaceListener(
		oldListener,
		oldListener != nil,
		func() (*http.Listener, error) { return http.New(addr, tunnel) },
		func() { httpListener = nil },
		func(listener *http.Listener) { httpListener = listener },
	); err != nil {
		return err
	}

	log.Infoln("HTTP proxy listening at: %s", httpListener.Address())
	return nil
}

func ReCreateSocks(port int, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateSocks(port, tunnel); err != nil {
		log.Errorln("Start SOCKS server error: %s", err.Error())
	}
}

func reCreateSocks(port int, tunnel C.Tunnel) error {
	socksMux.Lock()
	defer socksMux.Unlock()

	addr := currentAddress(port)

	if socksListener != nil && socksUDPListener != nil &&
		socksListener.RawAddress() == addr && socksUDPListener.RawAddress() == addr {
		return nil
	}

	if portIsZero(addr) {
		var err error
		if socksListener != nil {
			err = errors.Join(err, socksListener.Close())
			socksListener = nil
		}
		if socksUDPListener != nil {
			err = errors.Join(err, socksUDPListener.Close())
			socksUDPListener = nil
		}
		return err
	}

	oldTCP := socksListener
	oldUDP := socksUDPListener
	create := func() (*socks.Listener, *socks.UDPListener, error) {
		tcpListener, err := socks.New(addr, tunnel)
		if err != nil {
			return nil, nil, err
		}
		udpListener, err := socks.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			return nil, nil, err
		}
		return tcpListener, udpListener, nil
	}
	if err := replaceListenerPair(
		oldTCP,
		oldTCP != nil,
		oldUDP,
		oldUDP != nil,
		create,
		func() {
			socksListener = nil
			socksUDPListener = nil
		},
		func(tcpListener *socks.Listener, udpListener *socks.UDPListener) {
			socksListener = tcpListener
			socksUDPListener = udpListener
		},
	); err != nil {
		return err
	}

	log.Infoln("SOCKS proxy listening at: %s", socksListener.Address())
	return nil
}

func ReCreateRedir(port int, tunnel C.Tunnel) error {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	return reCreateRedir(port, tunnel)
}

func reCreateRedir(port int, tunnel C.Tunnel) error {
	redirMux.Lock()
	defer redirMux.Unlock()

	addr := currentAddress(port)
	if redirListener != nil && redirUDPListener != nil &&
		redirListener.RawAddress() == addr && redirUDPListener.RawAddress() == addr {
		return nil
	}
	if portIsZero(addr) {
		var err error
		if redirListener != nil {
			err = errors.Join(err, redirListener.Close())
			redirListener = nil
		}
		if redirUDPListener != nil {
			err = errors.Join(err, redirUDPListener.Close())
			redirUDPListener = nil
		}
		return err
	}

	oldTCP := redirListener
	oldUDP := redirUDPListener
	create := func() (*redir.Listener, *tproxy.UDPListener, error) {
		tcpListener, err := redir.New(addr, tunnel)
		if err != nil {
			return nil, nil, err
		}
		udpListener, err := tproxy.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			return nil, nil, err
		}
		return tcpListener, udpListener, nil
	}
	if err := replaceListenerPair(
		oldTCP,
		oldTCP != nil,
		oldUDP,
		oldUDP != nil,
		create,
		func() {
			redirListener = nil
			redirUDPListener = nil
		},
		func(tcpListener *redir.Listener, udpListener *tproxy.UDPListener) {
			redirListener = tcpListener
			redirUDPListener = udpListener
		},
	); err != nil {
		return err
	}
	log.Infoln("Redirect proxy listening at: %s", redirListener.Address())
	return nil
}

func ReCreateShadowSocks(shadowSocksConfig string, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateShadowSocks(shadowSocksConfig, tunnel); err != nil {
		log.Errorln("Start ShadowSocks server error: %s", err.Error())
	}
}

func reCreateShadowSocks(shadowSocksConfig string, tunnel C.Tunnel) error {
	ssMux.Lock()
	defer ssMux.Unlock()

	var ssConfig LC.ShadowsocksServer
	if shadowSocksConfig != "" {
		parsed, err := parseLegacyShadowSocksConfig(shadowSocksConfig)
		if err != nil {
			return err
		}
		ssConfig = parsed
	}

	if shadowSocksListener != nil {
		if shadowSocksListener.Config() == ssConfig.String() {
			return nil
		}
	}

	if !ssConfig.Enable {
		if shadowSocksListener == nil {
			return nil
		}
		err := shadowSocksListener.Close()
		shadowSocksListener = nil
		return err
	}

	oldListener := shadowSocksListener
	if err := replaceListener(
		oldListener,
		oldListener != nil,
		func() (C.MultiAddrListener, error) { return sing_shadowsocks.New(ssConfig, tunnel) },
		func() { shadowSocksListener = nil },
		func(listener C.MultiAddrListener) { shadowSocksListener = listener },
	); err != nil {
		return err
	}

	for _, addr := range shadowSocksListener.AddrList() {
		log.Infoln("ShadowSocks proxy listening at: %s", addr.String())
	}
	return nil
}

func ReCreateVmess(vmessConfig string, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateVmess(vmessConfig, tunnel); err != nil {
		log.Errorln("Start Vmess server error: %s", err.Error())
	}
}

func reCreateVmess(vmessConfig string, tunnel C.Tunnel) error {
	vmessMux.Lock()
	defer vmessMux.Unlock()

	var vsConfig LC.VmessServer
	if vmessConfig != "" {
		parsed, err := parseLegacyVmessConfig(vmessConfig)
		if err != nil {
			return err
		}
		vsConfig = parsed
	}

	if vmessListener != nil {
		if vmessListener.Config() == vsConfig.String() {
			return nil
		}
	}

	if !vsConfig.Enable {
		if vmessListener == nil {
			return nil
		}
		err := vmessListener.Close()
		vmessListener = nil
		return err
	}

	oldListener := vmessListener
	if err := replaceListener(
		oldListener,
		oldListener != nil,
		func() (*sing_vmess.Listener, error) { return sing_vmess.New(vsConfig, tunnel) },
		func() { vmessListener = nil },
		func(listener *sing_vmess.Listener) { vmessListener = listener },
	); err != nil {
		return err
	}

	for _, addr := range vmessListener.AddrList() {
		log.Infoln("Vmess proxy listening at: %s", addr.String())
	}
	return nil
}

func ReCreateTuic(config LC.TuicServer, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateTuic(config, tunnel); err != nil {
		log.Errorln("Start Tuic server error: %s", err.Error())
	}
}

func reCreateTuic(config LC.TuicServer, tunnel C.Tunnel) error {
	tuicMux.Lock()
	defer func() {
		LastTuicConf = config
		tuicMux.Unlock()
	}()

	if tuicListener != nil {
		if tuicListener.Config().String() == config.String() {
			return nil
		}
	}

	if !config.Enable {
		if tuicListener == nil {
			return nil
		}
		err := tuicListener.Close()
		tuicListener = nil
		return err
	}

	oldListener := tuicListener
	if err := replaceListener(
		oldListener,
		oldListener != nil,
		func() (*tuic.Listener, error) { return tuic.New(config, tunnel) },
		func() { tuicListener = nil },
		func(listener *tuic.Listener) { tuicListener = listener },
	); err != nil {
		return err
	}

	for _, addr := range tuicListener.AddrList() {
		log.Infoln("Tuic proxy listening at: %s", addr.String())
	}
	return nil
}

func ReCreateTProxy(port int, tunnel C.Tunnel) error {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	return reCreateTProxy(port, tunnel)
}

func reCreateTProxy(port int, tunnel C.Tunnel) error {
	tproxyMux.Lock()
	defer tproxyMux.Unlock()

	addr := currentAddress(port)
	if tproxyListener != nil && tproxyUDPListener != nil &&
		tproxyListener.RawAddress() == addr && tproxyUDPListener.RawAddress() == addr {
		return nil
	}
	if portIsZero(addr) {
		var err error
		if tproxyListener != nil {
			err = errors.Join(err, tproxyListener.Close())
			tproxyListener = nil
		}
		if tproxyUDPListener != nil {
			err = errors.Join(err, tproxyUDPListener.Close())
			tproxyUDPListener = nil
		}
		return err
	}

	oldTCP := tproxyListener
	oldUDP := tproxyUDPListener
	create := func() (*tproxy.Listener, *tproxy.UDPListener, error) {
		tcpListener, err := tproxy.New(addr, tunnel)
		if err != nil {
			return nil, nil, err
		}
		udpListener, err := tproxy.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			return nil, nil, err
		}
		return tcpListener, udpListener, nil
	}
	if err := replaceListenerPair(
		oldTCP,
		oldTCP != nil,
		oldUDP,
		oldUDP != nil,
		create,
		func() {
			tproxyListener = nil
			tproxyUDPListener = nil
		},
		func(tcpListener *tproxy.Listener, udpListener *tproxy.UDPListener) {
			tproxyListener = tcpListener
			tproxyUDPListener = udpListener
		},
	); err != nil {
		return err
	}
	log.Infoln("TProxy server listening at: %s", tproxyListener.Address())
	return nil
}

func ReCreateMixed(port int, tunnel C.Tunnel) error {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	return reCreateMixed(port, tunnel)
}

func reCreateMixed(port int, tunnel C.Tunnel) error {
	mixedMux.Lock()
	defer mixedMux.Unlock()

	addr := currentAddress(port)
	if mixedListener != nil && mixedUDPLister != nil &&
		mixedListener.RawAddress() == addr && mixedUDPLister.RawAddress() == addr {
		return nil
	}
	if portIsZero(addr) {
		var err error
		if mixedListener != nil {
			err = errors.Join(err, mixedListener.Close())
			mixedListener = nil
		}
		if mixedUDPLister != nil {
			err = errors.Join(err, mixedUDPLister.Close())
			mixedUDPLister = nil
		}
		return err
	}

	oldTCP := mixedListener
	oldUDP := mixedUDPLister
	create := func() (*mixed.Listener, *socks.UDPListener, error) {
		tcpListener, err := mixed.New(addr, tunnel)
		if err != nil {
			return nil, nil, err
		}
		udpListener, err := socks.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			return nil, nil, err
		}
		return tcpListener, udpListener, nil
	}
	if err := replaceListenerPair(
		oldTCP,
		oldTCP != nil,
		oldUDP,
		oldUDP != nil,
		create,
		func() {
			mixedListener = nil
			mixedUDPLister = nil
		},
		func(tcpListener *mixed.Listener, udpListener *socks.UDPListener) {
			mixedListener = tcpListener
			mixedUDPLister = udpListener
		},
	); err != nil {
		return err
	}
	log.Infoln("Mixed(http+socks) proxy listening at: %s", mixedListener.Address())
	return nil
}

func ReCreateTun(tunConf LC.Tun, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	if err := reCreateTun(tunConf, tunnel); err != nil {
		log.Errorln("Start TUN listening error: %s", err.Error())
	}
}

func reCreateTun(tunConf LC.Tun, tunnel C.Tunnel) error {
	tunConf.Sort()

	tunMux.Lock()
	defer func() {
		LastTunConf = tunConf
		tunMux.Unlock()
	}()

	if tunLister != nil && tunConf.Equal(LastTunConf) {
		tunLister.OnReload()
		return nil
	}

	if !tunConf.Enable {
		if tunLister == nil {
			return nil
		}
		err := tunLister.Close()
		tunLister = nil
		return err
	}

	oldListener := tunLister
	if err := replaceListener(
		oldListener,
		oldListener != nil,
		func() (*sing_tun.Listener, error) { return sing_tun.New(tunConf, tunnel) },
		func() { tunLister = nil },
		func(listener *sing_tun.Listener) { tunLister = listener },
	); err != nil {
		tunConf.Enable = false
		return err
	}

	log.Infoln("[TUN] Tun adapter listening at: %s", tunLister.Address())
	return nil
}

func PatchTunnel(tunnels []LC.Tunnel, tunnel C.Tunnel) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	tunnelMux.Lock()
	defer tunnelMux.Unlock()

	type addrProxy struct {
		network string
		addr    string
		target  string
		proxy   string
	}

	tcpOld := lo.Map(
		lo.Keys(tunnelTCPListeners),
		func(key string, _ int) addrProxy {
			parts := strings.Split(key, "/")
			return addrProxy{
				network: "tcp",
				addr:    parts[0],
				target:  parts[1],
				proxy:   parts[2],
			}
		},
	)
	udpOld := lo.Map(
		lo.Keys(tunnelUDPListeners),
		func(key string, _ int) addrProxy {
			parts := strings.Split(key, "/")
			return addrProxy{
				network: "udp",
				addr:    parts[0],
				target:  parts[1],
				proxy:   parts[2],
			}
		},
	)
	oldElm := lo.Union(tcpOld, udpOld)

	newElm := lo.FlatMap(
		tunnels,
		func(tunnel LC.Tunnel, _ int) []addrProxy {
			return lo.Map(
				tunnel.Network,
				func(network string, _ int) addrProxy {
					return addrProxy{
						network: network,
						addr:    tunnel.Address,
						target:  tunnel.Target,
						proxy:   tunnel.Proxy,
					}
				},
			)
		},
	)

	needClose, needCreate := lo.Difference(oldElm, newElm)

	for _, elm := range needClose {
		key := fmt.Sprintf("%s/%s/%s", elm.addr, elm.target, elm.proxy)
		if elm.network == "tcp" {
			tunnelTCPListeners[key].Close()
			delete(tunnelTCPListeners, key)
		} else {
			tunnelUDPListeners[key].Close()
			delete(tunnelUDPListeners, key)
		}
	}

	for _, elm := range needCreate {
		key := fmt.Sprintf("%s/%s/%s", elm.addr, elm.target, elm.proxy)
		if elm.network == "tcp" {
			l, err := LT.New(elm.addr, elm.target, elm.proxy, tunnel)
			if err != nil {
				log.Errorln("Start tunnel %s error: %s", elm.target, err.Error())
				continue
			}
			tunnelTCPListeners[key] = l
			log.Infoln("Tunnel(tcp/%s) proxy %s listening at: %s", elm.target, elm.proxy, tunnelTCPListeners[key].Address())
		} else {
			l, err := LT.NewUDP(elm.addr, elm.target, elm.proxy, tunnel)
			if err != nil {
				log.Errorln("Start tunnel %s error: %s", elm.target, err.Error())
				continue
			}
			tunnelUDPListeners[key] = l
			log.Infoln("Tunnel(udp/%s) proxy %s listening at: %s", elm.target, elm.proxy, tunnelUDPListeners[key].Address())
		}
	}
}

func PatchInboundListeners(newListenerMap map[string]C.InboundListener, tunnel C.Tunnel, dropOld bool) {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	inboundMux.Lock()
	defer inboundMux.Unlock()

	for name, newListener := range newListenerMap {
		if oldListener, ok := inboundListeners[name]; ok {
			if !oldListener.Config().Equal(newListener.Config()) {
				_ = oldListener.Close()
				delete(inboundListeners, name)
			} else {
				continue
			}
		}
		if err := newListener.Listen(tunnel); err != nil {
			log.Errorln("Listener %s listen err: %s", name, err.Error())
			continue
		}
		inboundListeners[name] = newListener
	}

	if dropOld {
		for name, oldListener := range inboundListeners {
			if _, ok := newListenerMap[name]; !ok {
				_ = oldListener.Close()
				delete(inboundListeners, name)
			}
		}
	}
}

// GetPorts return the ports of proxy servers
func GetPorts() *Ports {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return getPorts()
}

func getPorts() *Ports {
	ports := &Ports{}

	httpMux.Lock()
	if httpListener != nil {
		_, portStr, _ := net.SplitHostPort(httpListener.Address())
		port, _ := strconv.Atoi(portStr)
		ports.Port = port
	}
	httpMux.Unlock()

	socksMux.Lock()
	if socksListener != nil {
		_, portStr, _ := net.SplitHostPort(socksListener.Address())
		port, _ := strconv.Atoi(portStr)
		ports.SocksPort = port
	}
	socksMux.Unlock()

	redirMux.Lock()
	if redirListener != nil {
		_, portStr, _ := net.SplitHostPort(redirListener.Address())
		port, _ := strconv.Atoi(portStr)
		ports.RedirPort = port
	}
	redirMux.Unlock()

	tproxyMux.Lock()
	if tproxyListener != nil {
		_, portStr, _ := net.SplitHostPort(tproxyListener.Address())
		port, _ := strconv.Atoi(portStr)
		ports.TProxyPort = port
	}
	tproxyMux.Unlock()

	mixedMux.Lock()
	if mixedListener != nil {
		_, portStr, _ := net.SplitHostPort(mixedListener.Address())
		port, _ := strconv.Atoi(portStr)
		ports.MixedPort = port
	}
	mixedMux.Unlock()

	ssMux.Lock()
	if shadowSocksListener != nil {
		ports.ShadowSocksConfig = shadowSocksListener.Config()
	}
	ssMux.Unlock()

	vmessMux.Lock()
	if vmessListener != nil {
		ports.VmessConfig = vmessListener.Config()
	}
	vmessMux.Unlock()

	return ports
}

func portIsZero(addr string) bool {
	_, port, err := net.SplitHostPort(addr)
	if port == "0" || port == "" || err != nil {
		return true
	}
	return false
}

func genAddr(host string, port int, allowLan bool) string {
	if allowLan {
		if host == "*" {
			return fmt.Sprintf(":%d", port)
		}
		return fmt.Sprintf("%s:%d", host, port)
	}

	return fmt.Sprintf("127.0.0.1:%d", port)
}

func closeTunListener() {
	if tunLister != nil {
		tunLister.Close()
		tunLister = nil
	}
}

func Cleanup() {
	_ = StopListener()
}
