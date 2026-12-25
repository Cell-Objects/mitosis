package listen

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
)

const (
	firstAutoPort = 8080
	lastAutoPort  = 8099

	descriptorsPerCell = 8
	minResidentCells   = 1_000
)

type Internal struct {
	net.Listener
	Advertise common.Advertise
}

func Public(listen common.Listen, probes policyline.Probes) (net.Listener, error) {
	return bind(listen, "--listen", probes)
}

func BindInternal(listen common.Listen, advertise string, allowPublic bool, probes policyline.Probes) (*Internal, error) {
	listener, err := bind(listen, "--internal-listen", probes)
	if err != nil {
		return nil, err
	}
	address, err := advertised(advertise, boundAddress(listener), allowPublic)
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	return &Internal{Listener: listener, Advertise: address}, nil
}

func advertised(value string, bound netip.AddrPort, allowPublic bool) (common.Advertise, error) {
	advertise := common.Advertise{Addr: bound}
	if value != "" {
		var err error
		if advertise, err = common.ParseAdvertise(value); err != nil {
			return advertise, err
		}
	} else if bound.Addr().IsUnspecified() {
		return advertise, fmt.Errorf("--advertise is required when --internal-listen uses an unspecified address (%s).\n"+
			"Give the address peers should dial, for example --advertise 10.0.0.1:%d or --advertise node1.example.com:%d",
			bound, bound.Port(), bound.Port())
	}
	if advertise.IsPublicIP() && !allowPublic {
		return advertise, fmt.Errorf("--advertise %s is a public IP address; the internal listener "+
			"has an operator API that is unauthenticated unless CELLOBJECTS_OPERATOR_TOKEN "+
			"is set, and peer HTTP carries application data (and that token) "+
			"without built-in TLS. Use a private overlay, or pass "+
			"--unsafe-public-advertise to accept this exposure explicitly", advertise)
	}
	return advertise, nil
}

func bind(listen common.Listen, flag string, probes policyline.Probes) (net.Listener, error) {
	switch listen.Kind {
	case common.ListenAutoLoopback:
		return bindAuto(probes)
	case common.ListenLoopbackEphemeral:
		return bindAddress(netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), 0), flag, probes)
	case common.ListenExplicit:
	}
	address, err := netip.ParseAddrPort(listen.Address)
	if err != nil {
		return nil, fmt.Errorf("%s must be an IP socket address such as 127.0.0.1:8080", flag)
	}
	return bindAddress(address, flag, probes)
}

func bindAuto(probes policyline.Probes) (net.Listener, error) {
	var last error
	for port := uint16(firstAutoPort); port <= lastAutoPort; port++ {
		listener, err := bindAddress(netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), port), "--listen", probes)
		if !errors.Is(err, syscall.EADDRINUSE) {
			return listener, err
		}
		last = err
	}
	return nil, fmt.Errorf("no free managed demo port in 127.0.0.1:%d-%d: %w", firstAutoPort, lastAutoPort, last)
}

func bindAddress(address netip.AddrPort, flag string, probes policyline.Probes) (net.Listener, error) {
	network := "tcp4"
	if !address.Addr().Is4() {
		network = "tcp"
	}
	listener, err := line.Listen(context.Background(), network, address.String(), probes)
	if err != nil {
		return nil, fmt.Errorf("bind %s %s: %w", flag, address, err)
	}
	return listener, nil
}

func boundAddress(listener net.Listener) netip.AddrPort {
	address, err := netip.ParseAddrPort(listener.Addr().String())
	if err != nil {
		return netip.AddrPort{}
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port())
}

func RaiseFileLimit(log *slog.Logger) {
	var limit syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) != nil {
		return
	}
	if limit.Cur < limit.Max {
		raised := limit
		raised.Cur = raised.Max
		_ = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &raised)
		if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) != nil {
			return
		}
	}
	if cells := limit.Cur / descriptorsPerCell; cells < minResidentCells {
		log.Warn(fmt.Sprintf("the open-file limit caps this node near %d resident cells; raise it (ulimit -n %d, or LimitNOFILE= in the unit file)",
			cells, minResidentCells*descriptorsPerCell),
			"event", "file_limit_bounds_residency", "open_files", limit.Cur, "resident_cells", cells)
	}
}
