package dns

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/common/sockopt"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
)

var (
	address  string
	server   = &Server{}
	serverMu sync.Mutex

	dnsDefaultTTL uint32 = 600
)

type Server struct {
	serviceMu sync.RWMutex
	service   resolver.Service
	tcpServer *D.Server
	udpServer *D.Server
}

// ServeDNS implement D.Handler ServeDNS
func (s *Server) ServeDNS(w D.ResponseWriter, r *D.Msg) {
	s.serviceMu.RLock()
	service := s.service
	s.serviceMu.RUnlock()
	if service == nil {
		m := new(D.Msg)
		m.SetRcode(r, D.RcodeServerFailure)
		_ = w.WriteMsg(m)
		return
	}
	msg, err := service.ServeMsg(context.Background(), r)
	if err != nil {
		m := new(D.Msg)
		m.SetRcode(r, D.RcodeServerFailure)
		// does not matter if this write fails
		w.WriteMsg(m)
		return
	}
	msg.Compress = true
	w.WriteMsg(msg)
}

func (s *Server) SetService(service resolver.Service) {
	s.serviceMu.Lock()
	defer s.serviceMu.Unlock()
	s.service = service
}

func ReCreateServer(addr string, service resolver.Service) error {
	serverMu.Lock()
	defer serverMu.Unlock()

	if addr == address && service != nil {
		server.SetService(service)
		return nil
	}

	closeErr := closeServerLocked()

	server.SetService(nil)
	address = ""

	if addr == "" || service == nil {
		return closeErr
	}

	_, port, err := net.SplitHostPort(addr)
	if port == "0" || port == "" || err != nil {
		if err == nil {
			err = errors.New("DNS listen port must be greater than zero")
		}
		return errors.Join(closeErr, err)
	}

	p, err := inbound.ListenPacket("udp", addr)
	if err != nil {
		return errors.Join(closeErr, err)
	}
	if err := sockopt.UDPReuseaddr(p); err != nil {
		log.Warnln("Failed to Reuse UDP Address: %s", err)
	}
	l, err := inbound.Listen("tcp", addr)
	if err != nil {
		_ = p.Close()
		return errors.Join(closeErr, err)
	}

	nextServer := &Server{service: service}
	nextServer.udpServer = &D.Server{Addr: addr, PacketConn: p, Handler: nextServer}
	nextServer.tcpServer = &D.Server{Addr: addr, Listener: l, Handler: nextServer}
	server = nextServer
	address = addr

	log.Infoln("DNS server(UDP) listening at: %s", p.LocalAddr().String())
	log.Infoln("DNS server(TCP) listening at: %s", l.Addr().String())
	go func(s *D.Server) { _ = s.ActivateAndServe() }(nextServer.udpServer)
	go func(s *D.Server) { _ = s.ActivateAndServe() }(nextServer.tcpServer)
	return closeErr
}

func StopServer() error {
	return ReCreateServer("", nil)
}

func closeServerLocked() error {
	var errs []error
	if server.tcpServer != nil {
		errs = append(errs, shutdownServer(server.tcpServer))
		server.tcpServer = nil
	}
	if server.udpServer != nil {
		errs = append(errs, shutdownServer(server.udpServer))
		server.udpServer = nil
	}
	server.SetService(nil)
	address = ""
	return errors.Join(errs...)

}

func shutdownServer(s *D.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.ShutdownContext(ctx)
	if err != nil && strings.Contains(err.Error(), "server not started") {
		err = nil
	}
	if s.Listener != nil {
		if closeErr := s.Listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	if s.PacketConn != nil {
		if closeErr := s.PacketConn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}
