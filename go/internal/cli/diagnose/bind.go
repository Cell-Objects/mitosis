package diagnosecmd

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
)

const (
	firstAutoPort = 8080
	lastAutoPort  = 8099
)

func bindChecks(settings common.Settings) (checks []check, release func(), err error) {
	ingress, err := bind(settings.Listen, "--listen")
	if err != nil {
		return nil, nil, err
	}
	internal, err := bind(settings.InternalListen, "--internal-listen")
	if err != nil {
		_ = ingress.Close()
		return nil, nil, err
	}
	release = func() { _, _ = ingress.Close(), internal.Close() }
	advertise, err := advertised(settings, boundAddress(internal))
	if err != nil {
		release()
		return nil, nil, err
	}
	const bound = "bind check; diagnose does not serve"
	return []check{
		ok("listen "+boundAddress(ingress).String(), bound),
		ok("internal listen "+boundAddress(internal).String(), bound),
		ok("advertise "+advertise.String(), advertise.Scope()+"; direct reachability is not inferred"),
	}, release, nil
}

func advertised(settings common.Settings, listen netip.AddrPort) (common.Advertise, error) {
	advertise := common.Advertise{Addr: listen}
	if settings.Advertise.IsSome() {
		var err error
		if advertise, err = common.ParseAdvertise(settings.Advertise.Value); err != nil {
			return advertise, err
		}
	} else if listen.Addr().IsUnspecified() {
		return advertise, fmt.Errorf("--advertise is required when --internal-listen uses an unspecified address (%s).\n"+
			"Give the address peers should dial, for example --advertise 10.0.0.1:%d or --advertise node1.example.com:%d",
			listen, listen.Port(), listen.Port())
	}
	if advertise.IsPublicIP() && !settings.UnsafePublicAdvertise {
		return advertise, fmt.Errorf("--advertise %s is a public IP address; the internal listener "+
			"has an operator API that is unauthenticated unless CELLOBJECTS_OPERATOR_TOKEN "+
			"is set, and peer HTTP carries application data (and that token) "+
			"without built-in TLS. Use a private overlay, or pass "+
			"--unsafe-public-advertise to accept this exposure explicitly", advertise)
	}
	return advertise, nil
}

func bind(listen common.Listen, flag string) (net.Listener, error) {
	switch listen.Kind {
	case common.ListenAutoLoopback:
		return bindAuto()
	case common.ListenLoopbackEphemeral:
		return bindAddress("127.0.0.1:0", flag+" 127.0.0.1:0")
	case common.ListenExplicit:
	}
	address, err := netip.ParseAddrPort(listen.Address)
	if err != nil {
		return nil, fmt.Errorf("%s must be an IP socket address such as 127.0.0.1:8080: %w",
			flag, errors.New("invalid socket address syntax"))
	}
	return bindAddress(address.String(), flag+" "+address.String())
}

func bindAuto() (net.Listener, error) {
	var last error
	for port := firstAutoPort; port <= lastAutoPort; port++ {
		address := fmt.Sprintf("127.0.0.1:%d", port)
		listener, err := bindAddress(address, address)
		if !errors.Is(err, syscall.EADDRINUSE) {
			return listener, err
		}
		last = errors.Unwrap(err)
	}
	return nil, fmt.Errorf("no free managed demo port in 127.0.0.1:%d-%d: %s", firstAutoPort, lastAutoPort, last.Error())
}

func bindAddress(address, subject string) (net.Listener, error) {
	network := "tcp4"
	if parsed, err := netip.ParseAddrPort(address); err == nil && !parsed.Addr().Is4() {
		network = "tcp"
	}
	listener, err := net.Listen(network, address)
	if err != nil {
		return nil, fmt.Errorf("bind %s: %w", subject, err)
	}
	return listener, nil
}

func boundAddress(listener net.Listener) netip.AddrPort {
	tcp, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return netip.AddrPort{}
	}
	address := tcp.AddrPort()
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port())
}
