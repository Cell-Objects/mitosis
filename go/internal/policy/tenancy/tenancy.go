package tenancy

import (
	"errors"
	"strings"
)

const MaxIDLength = 63

const Operator = "operator"

func Reserved(customer string) bool {
	return customer == Operator || customer == "shard" || customer == "quarantine"
}

func ValidID(s string) bool {
	if s == "" || len(s) > MaxIDLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch {
		case b >= 'a' && b <= 'z', b >= '0' && b <= '9':
		case b == '-' && i > 0:
		default:
			return false
		}
	}
	return true
}

func Key(customer, app string) string {
	if customer == "" {
		return app
	}
	return customer + "." + app
}

func Split(key string) (customer, app string, ok bool) {
	c, a, dotted := strings.Cut(key, ".")
	switch {
	case !dotted && ValidID(key):
		return "", key, true
	case dotted && ValidID(c) && ValidID(a):
		return c, a, true
	}
	return "", "", false
}

func ValidKey(s string) bool {
	_, _, ok := Split(s)
	return ok
}

func ServesCustomers(customers []string) bool {
	for _, c := range customers {
		if c != "" {
			return true
		}
	}
	return false
}

func ActsFor(nodeFleet, appFleet string) bool {
	return nodeFleet != "" && nodeFleet == appFleet
}

func TokenOnHost(tokenCustomer, hostCustomer string) bool {
	return tokenCustomer != "" && tokenCustomer == hostCustomer
}

var ErrNotFound = errors.New("not found")

type Directory interface {
	AppFleet(key string) (fleet string, ok bool)
	ServesCustomer(fleet, customer string) bool
}

type Request struct {
	TokenCustomer, HostCustomer string
	App                         string
	NodeFleet                   string
}

func Authorize(r Request, d Directory) (string, error) {
	if d == nil || !TokenOnHost(r.TokenCustomer, r.HostCustomer) || r.NodeFleet == "" {
		return "", ErrNotFound
	}
	if r.App == "" {
		if !d.ServesCustomer(r.NodeFleet, r.HostCustomer) {
			return "", ErrNotFound
		}
		return "", nil
	}
	if !ValidID(r.App) {
		return "", ErrNotFound
	}
	customer := r.TokenCustomer
	if customer == Operator {
		customer = ""
	}
	key := Key(customer, r.App)
	fleet, ok := d.AppFleet(key)
	if !ok || !ActsFor(r.NodeFleet, fleet) {
		return "", ErrNotFound
	}
	return key, nil
}
