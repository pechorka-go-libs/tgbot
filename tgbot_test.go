package tgbot_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pechorka-go-libs/tgbot"
)

func TestGetUpdates(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		expectedReq := tgbot.GetUpdatesRequest{
			Offset:         42,
			Limit:          2,
			TimeoutSeconds: 10,
			AllowedUpdates: []string{"message"},
		}

		expectedUpdates := []tgbot.Update{
			{
				UpdateID: 100,
				Message: &tgbot.Message{
					ID:   1,
					Text: "hi",
					Date: 10,
				},
			},
			{
				UpdateID: 101,
				Message: &tgbot.Message{
					ID:   2,
					Text: "there",
					Date: 11,
				},
			},
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assertEqual(t, http.MethodPost, r.Method)
			assertEqual(t, "/getUpdates", r.URL.Path)

			var gotReq tgbot.GetUpdatesRequest
			assertNoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

			assertEqual(t, expectedReq.Offset, gotReq.Offset)
			assertEqual(t, expectedReq.Limit, gotReq.Limit)
			assertEqual(t, expectedReq.TimeoutSeconds, gotReq.TimeoutSeconds)
			assertEqual(t, len(expectedReq.AllowedUpdates), len(gotReq.AllowedUpdates))

			for i := range expectedReq.AllowedUpdates {
				assertEqual(t, expectedReq.AllowedUpdates[i], gotReq.AllowedUpdates[i])
			}

			resp := tgbot.TgAPIResponse[[]tgbot.Update]{
				OK:     true,
				Result: expectedUpdates,
			}

			assertNoError(t, json.NewEncoder(w).Encode(resp))
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		updates, err := api.GetUpdates(t.Context(), expectedReq)
		assertNoError(t, err)
		assertEqual(t, len(expectedUpdates), len(updates))

		for i := range expectedUpdates {
			assertEqual(t, expectedUpdates[i].UpdateID, updates[i].UpdateID)
			assertEqual(t, expectedUpdates[i].Message.ID, updates[i].Message.ID)
			assertEqual(t, expectedUpdates[i].Message.Text, updates[i].Message.Text)
			assertEqual(t, expectedUpdates[i].Message.Date, updates[i].Message.Date)
		}
	})

	t.Run("telegram returns error", func(t *testing.T) {
		const description = "bad request"

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			resp := tgbot.TgAPIResponse[[]tgbot.Update]{
				OK:               false,
				ErrorDescription: description,
			}

			assertNoError(t, json.NewEncoder(w).Encode(resp))
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		_, err := api.GetUpdates(t.Context(), tgbot.GetUpdatesRequest{})
		assertError(t, err)
		assertEqual(t, "telegram returned error: "+description, err.Error())
	})

	t.Run("request fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, writeErr := w.Write([]byte("not-a-json"))
			assertNoError(t, writeErr)
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		_, err := api.GetUpdates(t.Context(), tgbot.GetUpdatesRequest{})
		assertError(t, err)
	})
}

func TestSendMessage(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		expectedReq := tgbot.SendMsgRequest{
			ChatID: 10,
			Text:   "hello",
		}

		expectedMsg := tgbot.Message{
			ID:   99,
			Text: expectedReq.Text,
			Date: 123,
			From: tgbot.User{ID: 1},
			Chat: tgbot.Chat{ID: expectedReq.ChatID},
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assertEqual(t, http.MethodPost, r.Method)
			assertEqual(t, "/sendMessage", r.URL.Path)

			var gotReq tgbot.SendMsgRequest
			assertNoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

			assertEqual(t, expectedReq.ChatID, gotReq.ChatID)
			assertEqual(t, expectedReq.Text, gotReq.Text)

			resp := tgbot.TgAPIResponse[tgbot.Message]{
				OK:     true,
				Result: expectedMsg,
			}

			assertNoError(t, json.NewEncoder(w).Encode(resp))
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		msg, err := api.SendMessage(t.Context(), expectedReq)
		assertNoError(t, err)
		assertEqual(t, expectedMsg.ID, msg.ID)
		assertEqual(t, expectedMsg.Text, msg.Text)
		assertEqual(t, expectedMsg.Date, msg.Date)
		assertEqual(t, expectedMsg.From.ID, msg.From.ID)
		assertEqual(t, expectedMsg.Chat.ID, msg.Chat.ID)
	})

	t.Run("telegram returns error", func(t *testing.T) {
		const description = "bad request"

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			resp := tgbot.TgAPIResponse[tgbot.Message]{
				OK:               false,
				ErrorDescription: description,
			}

			assertNoError(t, json.NewEncoder(w).Encode(resp))
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		_, err := api.SendMessage(t.Context(), tgbot.SendMsgRequest{ChatID: 1, Text: "hi"})
		assertError(t, err)
		assertEqual(t, "telegram returned error: "+description, err.Error())
	})

	t.Run("request fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, writeErr := w.Write([]byte("not-a-json"))
			assertNoError(t, writeErr)
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		_, err := api.SendMessage(t.Context(), tgbot.SendMsgRequest{ChatID: 1, Text: "hi"})
		assertError(t, err)
	})

	t.Run("chat id is required", func(t *testing.T) {
		api := tgbot.API{BaseURL: ""}

		_, err := api.SendMessage(t.Context(), tgbot.SendMsgRequest{Text: "hi"})
		assertError(t, err)
		assertEqual(t, "chat_id is required", err.Error())
	})

	t.Run("text is required", func(t *testing.T) {
		api := tgbot.API{BaseURL: ""}

		_, err := api.SendMessage(t.Context(), tgbot.SendMsgRequest{ChatID: 1})
		assertError(t, err)
		assertEqual(t, "text is required", err.Error())
	})
}

func TestStreamUpdates(t *testing.T) {
	t.Run("delivers updates then closes on cancel", func(t *testing.T) {
		requestsCh := make(chan tgbot.GetUpdatesRequest, 10)

		updatesResponses := [][]tgbot.Update{
			{
				{UpdateID: 6},
				{UpdateID: 7},
			},
			{},
		}

		var call int

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assertEqual(t, http.MethodPost, r.Method)
			assertEqual(t, "/getUpdates", r.URL.Path)

			var gotReq tgbot.GetUpdatesRequest
			assertNoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

			requestsCh <- gotReq

			resp := tgbot.TgAPIResponse[[]tgbot.Update]{OK: true}
			if call < len(updatesResponses) {
				resp.Result = updatesResponses[call]
			}
			call++

			assertNoError(t, json.NewEncoder(w).Encode(resp))
		}))
		defer srv.Close()

		api := tgbot.API{BaseURL: srv.URL}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		updatesCh := api.StreamUpdates(ctx, tgbot.StreamUpdatesRequest{
			InitialGetUpdatesRequest: tgbot.GetUpdatesRequest{Offset: 5},
		})

		firstReq := receiveRequest(t, requestsCh)
		assertEqual(t, int64(5), firstReq.Offset)

		expected := updatesResponses[0]
		for _, expectedUpdate := range expected {
			select {
			case upd, ok := <-updatesCh:
				if !ok {
					t.Fatal("updates channel closed prematurely")
				}
				assertEqual(t, expectedUpdate.UpdateID, upd.UpdateID)
			case <-time.After(time.Second):
				t.Fatal("timeout waiting for update")
			}
		}

		secondReq := receiveRequest(t, requestsCh)
		assertEqual(t, expected[len(expected)-1].UpdateID+1, secondReq.Offset)

		cancel()

		select {
		case _, ok := <-updatesCh:
			if ok {
				t.Fatal("expected updates channel to be closed")
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for channel close")
		}
	})

	t.Run("logs errors when get updates fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, writeErr := w.Write([]byte("{"))
			assertNoError(t, writeErr)
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var logCalls []string

		logger := func(_ context.Context, msg string, _ ...any) {
			logCalls = append(logCalls, msg)
			cancel()
		}

		api := tgbot.API{BaseURL: srv.URL}

		updatesCh := api.StreamUpdates(ctx, tgbot.StreamUpdatesRequest{
			ErrorBackoff: time.Millisecond,
			ErrorLogger:  logger,
		})

		select {
		case _, ok := <-updatesCh:
			if ok {
				t.Fatal("expected updates channel to be closed on error")
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatal("timeout waiting for channel close")
		}

		assertEqual(t, 1, len(logCalls))
		assertEqual(t, "failed to request updates", logCalls[0])
	})
}

func receiveRequest(t *testing.T, ch <-chan tgbot.GetUpdatesRequest) tgbot.GetUpdatesRequest {
	t.Helper()
	select {
	case req := <-ch:
		return req
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for request")
		return tgbot.GetUpdatesRequest{}
	}
}

func assertEqual[T comparable](t *testing.T, expected, got T) {
	t.Helper()
	if expected != got {
		t.Fatalf("expected %v, got %v", expected, got)
	}
}

func assertNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func assertError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
}
