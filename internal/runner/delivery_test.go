package runner

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/client"
	"github.com/alxmyth/guildtap/internal/api"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/hub"
	"github.com/alxmyth/guildtap/internal/rules"
)

const (
	deliveryGuildID   = "111"
	deliveryChannelID = "222"
	deliveryAuthorID  = "333"
	deliveryURL       = "https://www.example.test/items/TEST123?name=first%2Bsecond&source=synthetic&tag=delivery-test"
	deliveryIDBase    = uint64(1290000000000000000)
	deliveryWait      = 5 * time.Second
)

// deliveryReceipt records application dequeue, after SDK decode/enqueue. Both
// this time and the producer's start retain their same-process monotonic clocks.
type deliveryReceipt struct {
	frame      client.Event
	dequeuedAt time.Time
}

type deliveryHarness struct {
	tb        testing.TB
	guild     *guildRun
	bootID    string
	receipts  chan deliveryReceipt
	done      chan struct{}
	runErr    error // written before done closes
	lastSeq   uint64
	delivered int
}

// newDeliveryHarness uses the production dispatch, normalization, rules, hub,
// HTTP handler and public SDK. It starts no browser or gateway socket. Diagnostic
// logging is disabled; audit is either nil or the explicitly supplied writer.
func newDeliveryHarness(tb testing.TB, audit io.Writer) *deliveryHarness {
	tb.Helper()
	srv := httptest.NewUnstartedServer(nil)
	cfg := &config.Config{
		Watch: []config.Watch{{GuildID: deliveryGuildID, ChannelIDs: []string{deliveryChannelID}}},
		API:   config.API{Listen: srv.Listener.Addr().String()},
		Rules: []config.Rule{
			{Name: "delivery-channel", ChannelIDs: []string{deliveryChannelID}},
			{Name: "delivery-match", ChannelIDs: []string{deliveryChannelID}, AuthorIDs: []string{deliveryAuthorID}, Pattern: "(?i)release available"},
			{Name: "unmatched", Pattern: "absent phrase"},
		},
	}
	rs, err := rules.Compile(cfg.Rules)
	if err != nil {
		srv.Close()
		tb.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	h := hub.New(hub.Options{BufferSize: 32, QueueSize: 64, EventsLog: audit, Logger: log})
	r := New(cfg, rs, h, log)
	handler, err := api.New(h, rs.Known, r.health).Handler(cfg.API.Listen)
	if err != nil {
		srv.Close()
		tb.Fatal(err)
	}
	srv.Config.Handler = handler
	srv.Start()
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.New(client.Options{URL: srv.URL + "/events", Rules: []string{"delivery-match"}, HTTPClient: srv.Client()})
	if err != nil {
		cancel()
		srv.Close()
		tb.Fatal(err)
	}
	out := make(chan client.Event, 4)
	harness := &deliveryHarness{tb: tb, guild: r.guilds[deliveryGuildID], bootID: h.BootID(), receipts: make(chan deliveryReceipt, 4), done: make(chan struct{})}
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			select {
			case <-ctx.Done():
				return
			case frame := <-out:
				receipt := deliveryReceipt{frame: frame, dequeuedAt: time.Now()}
				select {
				case harness.receipts <- receipt:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	go func() {
		harness.runErr = stream.Run(ctx, out)
		close(harness.done)
	}()
	tb.Cleanup(func() {
		cancel()
		select {
		case <-harness.done:
		case <-time.After(deliveryWait):
			tb.Error("delivery SDK did not stop after cancellation")
		}
		select {
		case <-consumerDone:
		case <-time.After(deliveryWait):
			tb.Error("delivery consumer did not stop after cancellation")
		}
		srv.Close()
	})
	// Connection setup and the initial handshake are outside measurement.
	hello := harness.receive().frame
	if hello.Connection == nil || hello.Connection.Schema != client.Schema || hello.Connection.BootID != h.BootID() || hello.Connection.Gap || hello.Connection.Replayed != 0 {
		tb.Fatalf("unexpected delivery handshake: %+v", hello)
	}
	return harness
}

func deliveryPayload(sequence int) ([]byte, string) {
	id := strconv.FormatUint(deliveryIDBase+uint64(sequence), 10)
	return fmt.Appendf(nil, `{"id":%q,"guild_id":%q,"channel_id":%q,"author":{"id":%q,"username":"synthetic-author"},"content":"Synthetic delivery probe","embeds":[{"title":"Release available","url":%q,"description":"Synthetic fixture only","fields":[{"name":"Source","value":"loopback"}]}]}`, id, deliveryGuildID, deliveryChannelID, deliveryAuthorID, deliveryURL), id
}

func (h *deliveryHarness) receive() deliveryReceipt {
	h.tb.Helper()
	select {
	case receipt := <-h.receipts:
		return receipt
	case <-h.done:
		h.tb.Fatalf("delivery SDK stopped unexpectedly: %v", h.runErr)
	case <-time.After(deliveryWait):
		h.tb.Fatal("timed out waiting for delivery")
	}
	return deliveryReceipt{}
}

// deliver publishes only one event at a time. Percentile time ends at the
// consumer's dequeue, which may precede synchronous audit completion. Returning
// waits for both OnDispatch (including audit) and receipt verification; benchmark
// ns/op therefore covers more work than the delivery percentile samples.
func (h *deliveryHarness) deliver(sequence int) time.Duration {
	h.tb.Helper()
	data, expectedID := deliveryPayload(sequence)
	started := time.Now()
	h.guild.OnDispatch(gateway.Dispatch{Type: "MESSAGE_CREATE", Data: data, ReceivedAt: started})
	receipt := h.receive()
	frame, message := receipt.frame, receipt.frame.Message
	if frame.Type != "message" || message == nil {
		h.tb.Fatalf("expected message %s, received %+v", expectedID, frame)
	}
	if message.MessageID != expectedID {
		h.tb.Fatalf("missing, duplicate or unexpected message: got %s, want %s", message.MessageID, expectedID)
	}
	bootID, sequenceID, ok := hub.ParseID(frame.ID)
	if !ok || bootID != h.bootID || sequenceID != h.lastSeq+1 || frame.ID != message.ID {
		h.tb.Fatalf("unexpected cursor %q (message cursor %q), previous sequence %d", frame.ID, message.ID, h.lastSeq)
	}
	if message.Schema != client.Schema || message.Replayed || message.Guild.ID != deliveryGuildID || message.Channel.ID != deliveryChannelID || message.Author.ID != deliveryAuthorID || message.Content != "Synthetic delivery probe" {
		h.tb.Fatalf("normalized message differs from synthetic fixture: %+v", message)
	}
	if !slices.Equal(message.MatchedRules, []string{"delivery-channel", "delivery-match"}) {
		h.tb.Fatalf("matched rules = %v", message.MatchedRules)
	}
	if len(message.Embeds) != 1 || message.Embeds[0].URL != deliveryURL || !slices.Equal(message.Links, []string{deliveryURL}) {
		h.tb.Fatalf("query-bearing embed URL changed: embeds=%+v links=%v", message.Embeds, message.Links)
	}
	h.lastSeq = sequenceID
	h.delivered++
	return receipt.dequeuedAt.Sub(started)
}

func TestDispatchToConsumer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		audit io.Writer
	}{{name: "no_audit"}, {name: "audit_to_discard", audit: io.Discard}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDeliveryHarness(t, tc.audit)
			const count = 32
			for i := 0; i < count; i++ {
				h.deliver(i)
				// A duplicate must not create another SSE message. The next
				// unique delivery is an ordered barrier that detects a leak.
				if i < count-1 {
					data, _ := deliveryPayload(i)
					h.guild.OnDispatch(gateway.Dispatch{Type: "MESSAGE_CREATE", Data: data, ReceivedAt: time.Now()})
				}
			}
			if h.delivered != count {
				t.Fatalf("delivered %d of %d messages", h.delivered, count)
			}
		})
	}
}
