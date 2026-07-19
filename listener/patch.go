package listener

import (
	"errors"
	"fmt"
)

type runtimeListenerCloser interface {
	Close() error
}

func closeRuntimeListener(closer runtimeListenerCloser) (err error) {
	if closer == nil {
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("listener close panic: %v", recovered))
		}
	}()
	return closer.Close()
}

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
	legacyMux.Lock()
	defer legacyMux.Unlock()
	ports := getPorts()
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
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	return stopListener()
}

func stopListener() error {
	var errs []error

	inboundMux.Lock()
	for name, inboundListener := range inboundListeners {
		if err := closeRuntimeListener(inboundListener); err != nil {
			errs = append(errs, err)
		}
		delete(inboundListeners, name)
	}
	inboundMux.Unlock()

	tunnelMux.Lock()
	for key, tunnelListener := range tunnelTCPListeners {
		if err := closeRuntimeListener(tunnelListener); err != nil {
			errs = append(errs, err)
		}
		delete(tunnelTCPListeners, key)
	}
	for key, tunnelListener := range tunnelUDPListeners {
		if err := closeRuntimeListener(tunnelListener); err != nil {
			errs = append(errs, err)
		}
		delete(tunnelUDPListeners, key)
	}
	tunnelMux.Unlock()

	socksMux.Lock()
	if socksListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(socksListener))
		socksListener = nil
	}
	if socksUDPListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(socksUDPListener))
		socksUDPListener = nil
	}
	socksMux.Unlock()

	httpMux.Lock()
	if httpListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(httpListener))
		httpListener = nil
	}
	httpMux.Unlock()

	redirMux.Lock()
	if redirListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(redirListener))
		redirListener = nil
	}
	if redirUDPListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(redirUDPListener))
		redirUDPListener = nil
	}
	redirMux.Unlock()

	tproxyMux.Lock()
	if tproxyListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(tproxyListener))
		tproxyListener = nil
	}
	if tproxyUDPListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(tproxyUDPListener))
		tproxyUDPListener = nil
	}
	tproxyMux.Unlock()

	mixedMux.Lock()
	if mixedListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(mixedListener))
		mixedListener = nil
	}
	if mixedUDPLister != nil {
		errs = appendCloseError(errs, closeRuntimeListener(mixedUDPLister))
		mixedUDPLister = nil
	}
	mixedMux.Unlock()

	tunMux.Lock()
	if tunLister != nil {
		errs = appendCloseError(errs, closeRuntimeListener(tunLister))
		tunLister = nil
	}
	tunMux.Unlock()

	ssMux.Lock()
	if shadowSocksListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(shadowSocksListener))
		shadowSocksListener = nil
	}
	ssMux.Unlock()

	vmessMux.Lock()
	if vmessListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(vmessListener))
		vmessListener = nil
	}
	vmessMux.Unlock()

	tuicMux.Lock()
	if tuicListener != nil {
		errs = appendCloseError(errs, closeRuntimeListener(tuicListener))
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
