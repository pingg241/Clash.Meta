package listener

import "errors"

type RuntimeState struct {
	Ports          Ports
	InboundCount   int
	TunnelTCPCount int
	TunnelUDPCount int
	Tun            bool
	ShadowSocks    bool
	Vmess          bool
	Tuic           bool
}

func GetRuntimeState() RuntimeState {
	ports := GetPorts()
	inboundMux.Lock()
	inboundCount := len(inboundListeners)
	inboundMux.Unlock()
	tunnelMux.Lock()
	tunnelTCPCount := len(tunnelTCPListeners)
	tunnelUDPCount := len(tunnelUDPListeners)
	tunnelMux.Unlock()
	tunMux.Lock()
	tunRunning := tunLister != nil
	tunMux.Unlock()
	ssMux.Lock()
	shadowSocksRunning := shadowSocksListener != nil
	ssMux.Unlock()
	vmessMux.Lock()
	vmessRunning := vmessListener != nil
	vmessMux.Unlock()
	tuicMux.Lock()
	tuicRunning := tuicListener != nil
	tuicMux.Unlock()
	return RuntimeState{
		Ports:          *ports,
		InboundCount:   inboundCount,
		TunnelTCPCount: tunnelTCPCount,
		TunnelUDPCount: tunnelUDPCount,
		Tun:            tunRunning,
		ShadowSocks:    shadowSocksRunning,
		Vmess:          vmessRunning,
		Tuic:           tuicRunning,
	}
}

// StopListener closes every runtime listener while preserving the last
// configuration so the same runtime can be started again.
func StopListener() error {
	var errs []error

	inboundMux.Lock()
	for name, inboundListener := range inboundListeners {
		if err := inboundListener.Close(); err != nil {
			errs = append(errs, err)
		}
		delete(inboundListeners, name)
	}
	inboundMux.Unlock()

	tunnelMux.Lock()
	for key, tunnelListener := range tunnelTCPListeners {
		if err := tunnelListener.Close(); err != nil {
			errs = append(errs, err)
		}
		delete(tunnelTCPListeners, key)
	}
	for key, tunnelListener := range tunnelUDPListeners {
		if err := tunnelListener.Close(); err != nil {
			errs = append(errs, err)
		}
		delete(tunnelUDPListeners, key)
	}
	tunnelMux.Unlock()

	socksMux.Lock()
	if socksListener != nil {
		errs = appendCloseError(errs, socksListener.Close())
		socksListener = nil
	}
	if socksUDPListener != nil {
		errs = appendCloseError(errs, socksUDPListener.Close())
		socksUDPListener = nil
	}
	socksMux.Unlock()

	httpMux.Lock()
	if httpListener != nil {
		errs = appendCloseError(errs, httpListener.Close())
		httpListener = nil
	}
	httpMux.Unlock()

	redirMux.Lock()
	if redirListener != nil {
		errs = appendCloseError(errs, redirListener.Close())
		redirListener = nil
	}
	if redirUDPListener != nil {
		errs = appendCloseError(errs, redirUDPListener.Close())
		redirUDPListener = nil
	}
	redirMux.Unlock()

	tproxyMux.Lock()
	if tproxyListener != nil {
		errs = appendCloseError(errs, tproxyListener.Close())
		tproxyListener = nil
	}
	if tproxyUDPListener != nil {
		errs = appendCloseError(errs, tproxyUDPListener.Close())
		tproxyUDPListener = nil
	}
	tproxyMux.Unlock()

	mixedMux.Lock()
	if mixedListener != nil {
		errs = appendCloseError(errs, mixedListener.Close())
		mixedListener = nil
	}
	if mixedUDPLister != nil {
		errs = appendCloseError(errs, mixedUDPLister.Close())
		mixedUDPLister = nil
	}
	mixedMux.Unlock()

	tunMux.Lock()
	if tunLister != nil {
		errs = appendCloseError(errs, tunLister.Close())
		tunLister = nil
	}
	tunMux.Unlock()

	ssMux.Lock()
	if shadowSocksListener != nil {
		errs = appendCloseError(errs, shadowSocksListener.Close())
		shadowSocksListener = nil
	}
	ssMux.Unlock()

	vmessMux.Lock()
	if vmessListener != nil {
		errs = appendCloseError(errs, vmessListener.Close())
		vmessListener = nil
	}
	vmessMux.Unlock()

	tuicMux.Lock()
	if tuicListener != nil {
		errs = appendCloseError(errs, tuicListener.Close())
		tuicListener = nil
	}
	tuicMux.Unlock()

	return errors.Join(errs...)
}

func appendCloseError(errs []error, err error) []error {
	if err != nil {
		return append(errs, err)
	}
	return errs
}
