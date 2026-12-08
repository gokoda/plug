package nats

import (
	"fmt"
	"hash/fnv"
	"strings"

	"github.com/gokoda/core/errs"
)

// route is where a Gokoda topic lives in JetStream.
//
//	persistent://acme/payroll/payroll-events
//	  stream   ACME_PAYROLL         subjects acme.payroll.>
//	  subjects acme.payroll.payroll-events.<partition>
//
//	payslips
//	  stream   PAYSLIPS             subjects payslips.>
//	  subjects payslips.<partition>
//
// A Pulsar-style name maps its tenant and namespace to one stream, so a
// namespace's topics and their dead-letter topics share it; a plain name
// gets a stream of its own. non-persistent:// names map the same way:
// JetStream always stores messages.
type route struct {
	topic   string // the Gokoda topic name
	base    string // the subject prefix: acme.payroll.payroll-events
	stream  string // ACME_PAYROLL
	filter  string // the stream's subjects: acme.payroll.>
	durable string // the topic's part of consumer names: payroll-events
}

// routeOf maps a topic name to its stream and subjects. Each part must be a
// valid NATS subject token: no dots, spaces, '*' or '>'.
func routeOf(topic string) (route, error) {
	rest, scheme := topic, false
	for _, prefix := range []string{"persistent://", "non-persistent://"} {
		if s, ok := strings.CutPrefix(topic, prefix); ok {
			rest, scheme = s, true
		}
	}
	if !scheme {
		if err := checkToken(topic, "topic", topic); err != nil {
			return route{}, err
		}
		return route{topic: topic, base: topic, stream: strings.ToUpper(topic), filter: topic + ".>", durable: topic}, nil
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return route{}, errs.Invalid("nats: topic %q must be <scheme>://<tenant>/<namespace>/<name> or a plain name", topic)
	}
	for i, what := range []string{"tenant", "namespace", "name"} {
		if err := checkToken(parts[i], what, topic); err != nil {
			return route{}, err
		}
	}
	tenant, ns, name := parts[0], parts[1], parts[2]
	return route{
		topic:   topic,
		base:    tenant + "." + ns + "." + name,
		stream:  strings.ToUpper(tenant + "_" + ns),
		filter:  tenant + "." + ns + ".>",
		durable: name,
	}, nil
}

func checkToken(s, what, topic string) error {
	if s == "" || strings.ContainsAny(s, ". \t\r\n*>") {
		return errs.Invalid("nats: the %s %q of topic %q must be non-empty without dots, spaces, '*' or '>'", what, s, topic)
	}
	return nil
}

// subject is the subject of one partition.
func (r route) subject(partition int) string { return fmt.Sprintf("%s.%d", r.base, partition) }

// scheduleSubject holds a scheduled message until it is due. It is in the
// stream but outside every partition, so consumers never see it.
func (r route) scheduleSubject(id string) string { return r.base + ".scheduled." + id }

// partitionOf picks a key's partition: the same key always lands in the
// same one, which is what keeps each key's messages in order.
func partitionOf(key string, partitions int) int {
	if partitions <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(partitions))
}
