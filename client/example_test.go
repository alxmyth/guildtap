package client_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/alxmyth/guildtap/client"
	"github.com/alxmyth/guildtap/event"
)

func Example() {
	// Stand in for a running service, which listens on the default URL.
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hello, _ := json.Marshal(event.Connection{Schema: event.Schema, Type: event.TypeStatus,
			State: event.StateOK, BootID: "boot", Cursor: "boot-0"})
		message, _ := json.Marshal(event.Message{Schema: event.Schema, Type: event.TypeMessage,
			ID: "boot-1", MessageID: "1323802873036800000", ContentText: "deploy finished"})
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: status\ndata: %s\n\nid: boot-1\nevent: message\ndata: %s\n\n", hello, message)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer service.Close()

	c, err := client.New(client.Options{URL: service.URL})
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan client.Event, 64)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, events) }()

	for ev := range events {
		switch {
		case ev.Connection != nil:
			fmt.Println("connected:", ev.Connection.State)
		case ev.Message != nil:
			fmt.Println("message:", ev.Message.ContentText)
			cancel()
		}
		if ctx.Err() != nil {
			break
		}
	}
	fmt.Println(<-done)
	// Output:
	// connected: ok
	// message: deploy finished
	// context canceled
}
