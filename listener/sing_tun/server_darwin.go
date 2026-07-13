//go:build darwin

package sing_tun

import (
	"errors"

	tun "github.com/metacubex/sing-tun"
	"golang.org/x/sys/unix"
)

// DarwinTunFileDescriptorProvider is installed by desktop embedders that keep
// the proxy core unprivileged and delegate utun setup to a narrow helper.
var DarwinTunFileDescriptorProvider func(tun.Options) (int, error)

// DarwinTunClosed is called after a Darwin TUN listener releases its FD.
var DarwinTunClosed func()

func tunNew(options tun.Options) (tun.Tun, error) {
	acquired := false
	if options.FileDescriptor == 0 {
		if DarwinTunFileDescriptorProvider == nil {
			return nil, errors.New("darwin TUN requires a privileged FD provider")
		}
		fd, err := DarwinTunFileDescriptorProvider(options)
		if err != nil {
			return nil, err
		}
		options.FileDescriptor = fd
		acquired = true
	}
	tunIf, err := tun.New(options)
	if err != nil && acquired {
		_ = unix.Close(options.FileDescriptor)
	}
	return tunIf, err
}

func releaseDarwinTun() {
	if DarwinTunClosed != nil {
		DarwinTunClosed()
	}
}
