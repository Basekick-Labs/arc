package mqtt

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestSubscriptionTopicFilters(t *testing.T) {
	for topic, valid := range map[string]bool{
		"plant/line1": true, "plant/+/temp": true, "plant/#": true, "#": true, "+": true, "/": true, "a//b": true,
		"$SYS/broker/load/#": true, "$share/arc/plant/#": true, "$share/arc//plant": true, "$queue/plant/+": true,
		"plant/#/temp": false, "plant#": false, "plant/te+mp": false, "a\x00b": false,
		"$share": false, "$shared": false, "$share/": false, "$share/arc": false, "$share/arc/": false, "$share//plant": false,
		"$share/a+/plant": false, "$share/arc/plant/#/x": false, "$share/arc/$share": false, "$queue/": false, "$queue/$share": false,
	} {
		err := ValidateCreateRequest(&CreateSubscriptionRequest{Name: "n", Broker: "tcp://broker:1883", Database: "iot", Topics: []string{"ok", topic}})
		if (err == nil) != valid {
			t.Errorf("%q: err = %v, want valid %v", topic, err, valid)
		}
		if err != nil && !strings.Contains(err.Error(), "topic") {
			t.Errorf("%q: the error does not name the topic: %v", topic, err)
		}
	}
}

// A stored subscription is refused at start only for an incomplete shared
// topic. Other topics the broker refuses do not stop the rest.
func TestStoredTopicsAtStart(t *testing.T) {
	for topic, refused := range map[string]bool{
		"$share": true, "$shared": true, "$share/arc/$share": true, "$queue/$share": true,
		"plant/#": false, "$share/arc/plant/#": false, "$share/arc": false, "plant/#/x": false,
	} {
		if err := checkRoutable([]string{"ok", topic}); (err != nil) != refused {
			t.Errorf("%q: err = %v, want refused %v", topic, err, refused)
		}
	}
	s := NewSubscriber(&Subscription{ID: "s", Name: "s", Broker: "tcp://127.0.0.1:1", ClientID: "c", Database: "iot", Topics: []string{"$share"}}, nil, nil, nil, zerolog.Nop())
	if err := s.Start(); err == nil || !strings.Contains(err.Error(), "shared subscription") {
		t.Errorf("err = %v, want the topic refused", err)
	}
}

// A stored topic that is not valid can stay through an update that does not
// set topics.
func TestManagerUpdateOfAStoredInvalidTopic(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()
	sub := &Subscription{
		ID: "legacy-2", Name: "legacy", Broker: "tcp://localhost:1883", ClientID: "c",
		Topics: []string{"plant/#/x"}, QoS: 1, Database: "iot",
	}
	sub.SetDefaults()
	if err := mgr.repo.Create(ctx, sub); err != nil {
		t.Fatal(err)
	}
	name := "renamed"
	if _, err := mgr.Update(ctx, sub.ID, &UpdateSubscriptionRequest{Name: &name}); err != nil {
		t.Errorf("an update that leaves topics alone was refused: %v", err)
	}
	if _, err := mgr.Update(ctx, sub.ID, &UpdateSubscriptionRequest{Topics: []string{"plant/#/x"}}); !errors.Is(err, ErrValidation) {
		t.Errorf("an update that sets an invalid topic: err = %v, want ErrValidation", err)
	}
	if _, err := mgr.Update(ctx, sub.ID, &UpdateSubscriptionRequest{Topics: []string{"plant/#"}}); err != nil {
		t.Errorf("an update that sets a valid topic was refused: %v", err)
	}
}
