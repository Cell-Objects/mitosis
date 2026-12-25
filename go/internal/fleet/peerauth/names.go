package peerauth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

const (
	headerSourcePlace    = "X-Cells-Peer-Source-Place"
	headerSourceRun      = "X-Cells-Peer-Source-Run"
	headerTargetPlace    = "X-Cells-Peer-Target-Place"
	headerTargetRun      = "X-Cells-Peer-Target-Run"
	headerNamesSignature = "X-Cells-Peer-Names-Signature"

	headerAnswerNode      = "X-Cells-Peer-Answer-Node"
	headerAnswerPlace     = "X-Cells-Peer-Answer-Place"
	headerAnswerRun       = "X-Cells-Peer-Answer-Run"
	headerAnswerCode      = "X-Cells-Peer-Answer-Code"
	headerAnswerSignature = "X-Cells-Peer-Answer-Signature"

	namesDomain  = "cells-peer-names-v1"
	answerDomain = "cells-peer-answer-v1"
)

type Code string

const (
	NoCode     Code = ""
	CodeNotMe  Code = "not-me"
	CodeReplay Code = "replay"
)

func CodeOf(err error) Code {
	var refusal VerifyError
	if !errors.As(err, &refusal) {
		return NoCode
	}
	switch refusal {
	case WrongTarget:
		return CodeNotMe
	case Replay:
		return CodeReplay
	case Unauthorized, IncompatibleVersion, ReplayCapacity:
	}
	return NoCode
}

func Signed(err error) bool {
	var refusal VerifyError
	if !errors.As(err, &refusal) {
		return err == nil
	}
	switch refusal {
	case WrongTarget, Replay, ReplayCapacity:
		return true
	case Unauthorized, IncompatibleVersion:
	}
	return false
}

type RequestNames struct {
	Source place.Names
	Target place.Names
}

type Answer interface{ answer() }

type Served struct {
	Node  string
	Names place.Names
}

type NotMe struct {
	Node  string
	Names place.Names
}

type Replayed struct {
	Node  string
	Names place.Names
}

type Unsigned struct{}

func (Served) answer()   {}
func (NotMe) answer()    {}
func (Replayed) answer() {}
func (Unsigned) answer() {}

type answerer struct {
	Node  string
	Names place.Names
	Code  Code
}

func (a *Auth) SetNames(names place.Names) {
	a.names.Store(&names)
}

func (a *Auth) Names() place.Names {
	if names := a.names.Load(); names != nil {
		return *names
	}
	return place.Names{}
}

type namesHolder = atomic.Pointer[place.Names]

func (a *Auth) SignNames(signed http.Header, target place.Names) error {
	own := a.Names()
	if own.IsZero() && target.IsZero() {
		return nil
	}
	first, ok := header(signed, headerSignature)
	if !ok {
		return errors.New("names go on a signed request")
	}
	names := RequestNames{Source: own, Target: target}
	if !own.IsZero() {
		signed.Set(headerSourcePlace, own.Place.String())
		signed.Set(headerSourceRun, own.Run.String())
	}
	if !target.Place.IsZero() {
		signed.Set(headerTargetPlace, target.Place.String())
	}
	if !target.Run.IsZero() {
		signed.Set(headerTargetRun, target.Run.String())
	}
	signed.Set(headerNamesSignature, hex.EncodeToString(a.namesMac(first, names)))
	return nil
}

func (a *Auth) VerifyNames(headers http.Header) (RequestNames, error) {
	signature, signed := header(headers, headerNamesSignature)
	if !signed {
		for _, name := range []string{headerSourcePlace, headerSourceRun, headerTargetPlace, headerTargetRun} {
			if len(headers.Values(name)) > 0 {
				return RequestNames{}, Unauthorized
			}
		}
		return RequestNames{}, nil
	}
	var names RequestNames
	var err error
	if names.Source.Place, err = placeHeader(headers, headerSourcePlace, false); err != nil {
		return RequestNames{}, Unauthorized
	}
	if names.Source.Run, err = runHeader(headers, headerSourceRun, false); err != nil {
		return RequestNames{}, Unauthorized
	}
	if names.Source.Place.IsZero() != names.Source.Run.IsZero() {
		return RequestNames{}, Unauthorized
	}
	if names.Target.Place, err = placeHeader(headers, headerTargetPlace, false); err != nil {
		return RequestNames{}, Unauthorized
	}
	if names.Target.Run, err = runHeader(headers, headerTargetRun, false); err != nil {
		return RequestNames{}, Unauthorized
	}
	first, _ := header(headers, headerSignature)
	var got [sha256.Size]byte
	if !decodeHex(got[:], signature) || !hmac.Equal(got[:], a.namesMac(first, names)) {
		return RequestNames{}, Unauthorized
	}
	return names, nil
}

func (a *Auth) SignAnswer(request http.Header, method, pathAndQuery string, status int, code Code, body []byte) http.Header {
	own := a.Names()
	nonce, ok := header(request, headerNonce)
	if own.IsZero() || !ok {
		return nil
	}
	by := answerer{Node: a.source, Names: own, Code: code}
	answer := http.Header{
		headerAnswerNode:      {by.Node},
		headerAnswerPlace:     {own.Place.String()},
		headerAnswerRun:       {own.Run.String()},
		headerAnswerSignature: {hex.EncodeToString(a.answerMac(nonce, method, pathAndQuery, status, by, sha256Hex(body)))},
	}
	if code != NoCode {
		answer.Set(headerAnswerCode, string(code))
	}
	return answer
}

func (a *Auth) ReadAnswer(request http.Header, method, pathAndQuery string, status int, answer http.Header, body []byte) Answer {
	by, ok := a.verifyAnswer(request, method, pathAndQuery, status, answer, body)
	if !ok {
		return Unsigned{}
	}
	switch by.Code {
	case NoCode:
		return Served{Node: by.Node, Names: by.Names}
	case CodeNotMe:
		return NotMe{Node: by.Node, Names: by.Names}
	case CodeReplay:
		return Replayed{Node: by.Node, Names: by.Names}
	}
	return Unsigned{}
}

func (a *Auth) verifyAnswer(request http.Header, method, pathAndQuery string, status int, answer http.Header, body []byte) (by answerer, ok bool) {
	nonce, hasNonce := header(request, headerNonce)
	signature, signed := header(answer, headerAnswerSignature)
	if !hasNonce || !signed {
		return answerer{}, false
	}
	by.Node, _ = header(answer, headerAnswerNode)
	if !peer.ValidIdentity(by.Node) {
		return answerer{}, false
	}
	var err error
	if by.Names.Place, err = placeHeader(answer, headerAnswerPlace, true); err != nil {
		return answerer{}, false
	}
	if by.Names.Run, err = runHeader(answer, headerAnswerRun, true); err != nil {
		return answerer{}, false
	}
	code, _ := header(answer, headerAnswerCode)
	by.Code = Code(code)
	var got [sha256.Size]byte
	if !decodeHex(got[:], signature) || !hmac.Equal(got[:], a.answerMac(nonce, method, pathAndQuery, status, by, sha256Hex(body))) {
		return answerer{}, false
	}
	return by, true
}

func (a *Auth) namesMac(first string, names RequestNames) []byte {
	mac := hmac.New(sha256.New, a.key[:])
	mac.Write([]byte(namesDomain + "\n" + first + "\n" + names.Source.Place.String() + "\n" + names.Source.Run.String() + "\n" +
		names.Target.Place.String() + "\n" + names.Target.Run.String()))
	return mac.Sum(nil)
}

func (a *Auth) answerMac(nonce, method, pathAndQuery string, status int, by answerer, bodyHash string) []byte {
	mac := hmac.New(sha256.New, a.key[:])
	mac.Write([]byte(answerDomain + "\n" + nonce + "\n" + method + "\n" + pathAndQuery + "\n" + strconv.Itoa(status) + "\n" +
		by.Node + "\n" + by.Names.Place.String() + "\n" + by.Names.Run.String() + "\n" + string(by.Code) + "\n" + bodyHash))
	return mac.Sum(nil)
}

func placeHeader(headers http.Header, name string, required bool) (place.ID, error) {
	text, ok := header(headers, name)
	if !ok {
		if required || len(headers.Values(name)) > 0 {
			return place.ID{}, Unauthorized
		}
		return place.ID{}, nil
	}
	return place.ParseID(text)
}

func runHeader(headers http.Header, name string, required bool) (place.Run, error) {
	text, ok := header(headers, name)
	if !ok {
		if required || len(headers.Values(name)) > 0 {
			return place.Run{}, Unauthorized
		}
		return place.Run{}, nil
	}
	return place.ParseRun(text)
}
