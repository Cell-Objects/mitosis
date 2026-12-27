package devcmd

import (
	"fmt"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

const (
	boldCyan  = "1;36"
	boldGreen = "1;32"
	boldRed   = "1;31"
	dimmed    = "2"
	red       = "31"
	yellow    = "33"
)

type console struct {
	env   *common.Env
	color bool
}

func newConsole(env *common.Env) console {
	force, forced := env.Raw("FORCE_COLOR")
	_, refused := env.Raw("NO_COLOR")
	return console{env: env, color: !refused && (forced && force != "0" || env.StdoutIsTerminal)}
}

func (c console) paint(style, text string) common.Clean {
	return c.colour(style, common.Clean(shown.Line(text)))
}

func (c console) colour(style string, text common.Clean) common.Clean {
	if !c.color {
		return text
	}
	return "\x1b[" + common.Clean(style) + "m" + text + "\x1b[0m"
}

func (c console) header() { c.env.Note("%s", c.paint(boldCyan, "cellobjects dev")) }

func (c console) detail(label, value string) {
	c.env.Note("  %s  %s", c.paint(dimmed, fmt.Sprintf("%-7s", label)), value)
}

func (c console) progress(message string) {
	c.env.Note("  %s %s", c.paint(yellow, "●"), message)
}

func (c console) ready(origin string) {
	c.env.Note("  %s  %s", c.paint(boldGreen, "ready"), c.paint(boldCyan, origin))
}

func (c console) log(line string) {
	style := dimmed
	if isErrorRecord(line) {
		style = red
	} else if strings.Contains(line, " WARN ") {
		style = yellow
	}
	c.env.Note("%s", c.colour(style, common.Clean(line)))
}

func (c console) failure(message string) {
	c.env.Note("  %s %s", c.paint(boldRed, "error"), common.Indented(message, "    "))
}

func isErrorRecord(line string) bool { return strings.Contains(line, " ERROR ") }
