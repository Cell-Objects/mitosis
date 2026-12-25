package httpstatus

import (
	"net/http"
	"strconv"
)

func Display(code int) string {
	reason := map[int]string{
		http.StatusNonAuthoritativeInfo:         "Non Authoritative Information",
		http.StatusRequestEntityTooLarge:        "Payload Too Large",
		http.StatusRequestURITooLong:            "URI Too Long",
		http.StatusRequestedRangeNotSatisfiable: "Range Not Satisfiable",
	}[code]
	if reason == "" {
		reason = http.StatusText(code)
	}
	if reason == "" {
		reason = "<unknown status code>"
	}
	return strconv.Itoa(code) + " " + reason
}
