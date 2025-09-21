package tgbot_test

import (
	"context"
	"os"
	"os/signal"

	"github.com/pechorka-go-libs/tgbot"
)

func ExampleAPI_StreamUpdates() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Kill, os.Interrupt)
	defer cancel()

	api := tgbot.NewAPI("token")

	updates := api.StreamUpdates(ctx, tgbot.StreamUpdatesRequest{})

	for upd := range updates { // updates will be closed on canceled context
		_ = upd // handle update
	}
}
