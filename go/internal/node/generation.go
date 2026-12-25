package node

import (
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
)

func (n *Node) generationChanged(id uint64, d *deployment) {
	message := actor.MsgGenerationChanged{Generation: id, MaxAgeMs: n.cells.settings.deployMaxAgeMs, EagerClasses: eagerClasses(d)}
	err := n.cells.handle.Tell(message)
	traceGenerationChanged(message, err)
	if err != nil {
		n.log.Error("the core did not take the new generation", "event", "generation_change_unposted", "generation", id, logline.Error(err))
	}
}

func eagerClasses(d *deployment) []string {
	var classes []string
	for _, class := range d.worker.GetDoClasses() {
		if deploy.IsReservedClass(class) {
			classes = append(classes, class)
		}
	}
	if len(cronsOf(d.worker)) > 0 {
		classes = append(classes, cron.ReservedClass)
	}
	slices.Sort(classes)
	return slices.Compact(classes)
}
