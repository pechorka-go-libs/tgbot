package tgbot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

type ErrorLoggerFunc func(ctx context.Context, msg string, args ...any)

type API struct {
	BaseURL string
}

func DefaultErrorLogger(ctx context.Context, msg string, args ...any) {
	slog.ErrorContext(ctx, msg, args...)
}

func NewAPI(token string) API {
	return API{
		BaseURL: "https://api.telegram.org/bot" + token,
	}
}

type StreamUpdatesRequest struct {
	InitialGetUpdatesRequest GetUpdatesRequest
	// How long to wait between requests on error.
	// Default is 10 seconds
	ErrorBackoff time.Duration
	// If updates channel, that were returned by this function,
	// was full for this time, will log warning.
	// Default is 1 minute
	UpdateConsumeTimeout time.Duration
	// optional logger override
	ErrorLogger ErrorLoggerFunc
}

func (a API) StreamUpdates(ctx context.Context, req StreamUpdatesRequest) <-chan Update {
	updatesCh := make(chan Update, 100)

	backoff := orDefaultC(req.ErrorBackoff, 10*time.Second)
	updateConsumeTimeout := orDefaultC(req.UpdateConsumeTimeout, time.Minute)
	errorLogger := orDefault(req.ErrorLogger != nil, req.ErrorLogger, DefaultErrorLogger)
	offset := req.InitialGetUpdatesRequest.Offset

	go func() {
		defer close(updatesCh)

		getUpdatesReq := req.InitialGetUpdatesRequest

		updateConsumeTimer := time.NewTimer(0)
		defer updateConsumeTimer.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			getUpdatesReq.Offset = offset
			updates, err := a.GetUpdates(ctx, getUpdatesReq)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return
				}
				errorLogger(ctx, "failed to request updates", "error", err, "request", getUpdatesReq)
				time.Sleep(backoff)
				continue
			}

			for _, upd := range updates {
				updateConsumeTimer.Reset(updateConsumeTimeout)

				select {
				case <-ctx.Done():
					return
				case updatesCh <- upd:
					offset = upd.UpdateID + 1
				case <-updateConsumeTimer.C:
					errorLogger(ctx, "you did't consumed update for a long time, is everything ok?",
						"update_id", upd.UpdateID,
					)
				}
			}
		}
	}()

	return updatesCh
}

func orDefaultC[T comparable](userValue, defaultValue T) T {
	var zero T
	if userValue == zero {
		return defaultValue
	}

	return userValue
}

func orDefault[T any](or bool, userValue, defaultValue T) T {
	if !or {
		return defaultValue
	}

	return userValue
}

type GetUpdatesRequest struct {
	Offset         int64    `json:"offset,omitempty"`
	Limit          int64    `json:"limit,omitempty"`
	TimeoutSeconds int64    `json:"timeout,omitempty"`
	AllowedUpdates []string `json:"allowed_updates,omitempty"`
}

// https://core.telegram.org/bots/api#getupdates
func (a API) GetUpdates(ctx context.Context, req GetUpdatesRequest) ([]Update, error) {
	url := a.BaseURL + "/getUpdates"
	var resp TgAPIResponse[[]Update]
	err := post(ctx, url, req, &resp)
	if err != nil {
		return nil, errsWrap(err, "failed to request updates")
	}

	if !resp.OK {
		return nil, fmt.Errorf("telegram returned error: %s", resp.ErrorDescription)
	}

	return resp.Result, nil
}

func GetUpdates(ctx context.Context, token string, req GetUpdatesRequest) ([]Update, error) {
	api := NewAPI(token)
	return api.GetUpdates(ctx, req)
}

type SendMsgRequest struct {
	ChatID                int64  `json:"chat_id"`
	Text                  string `json:"text"`
	ParseMode             string `json:"parse_mode,omitempty"`
	DisableWebPagePreview bool   `json:"disable_web_page_preview,omitempty"`
	DisableNotification   bool   `json:"disable_notification,omitempty"`
	ReplyToMessageID      int64  `json:"reply_to_message_id,omitempty"`
}

// https://core.telegram.org/bots/api#sendmessage
func (a API) SendMessage(ctx context.Context, req SendMsgRequest) (Message, error) {
	if req.ChatID == 0 {
		return Message{}, errors.New("chat_id is required")
	}

	if req.Text == "" {
		return Message{}, errors.New("text is required")
	}

	url := a.BaseURL + "/sendMessage"
	var resp TgAPIResponse[Message]
	err := post(ctx, url, req, &resp)
	if err != nil {
		return Message{}, errsWrap(err, "failed to send message")
	}

	if !resp.OK {
		return Message{}, fmt.Errorf("telegram returned error: %s", resp.ErrorDescription)
	}

	return resp.Result, nil
}

func SendMessage(ctx context.Context, token string, req SendMsgRequest) (Message, error) {
	api := NewAPI(token)
	return api.SendMessage(ctx, req)
}

func post[Req, Resp any](ctx context.Context, url string, req Req, resp Resp) error {
	reqBytes, err := json.Marshal(req)
	if err != nil {
		return errsWrap(err, "failed to marshal request")
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBytes))
	if err != nil {
		return errsWrap(err, "failed to create request")
	}
	httpReq.Header.Add("Content-Type", "application/json")

	httpResp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return errors.Join(
			errsWrap(err, "failed to do request"),
			errsWrap(drainAndCloseResponse(httpResp), "also failed to close response body"),
		)
	}

	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return errors.Join(
			errsWrap(err, "failed to decode response"),
			errsWrap(drainAndCloseResponse(httpResp), "also failed to close response body"),
		)
	}

	return errsWrap(drainAndCloseResponse(httpResp), "failed to close response body")
}

// have to drain response body, otherwise the connection will not be reused
func drainAndCloseResponse(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}

	_, drainErr := io.Copy(io.Discard, resp.Body)
	closeError := resp.Body.Close()
	return errors.Join(
		errsWrap(drainErr, "failed to drain response body"),
		errsWrap(closeError, "failed to close response body"),
	)
}

func errsWrap(err error, msg string, args ...any) error {
	if err == nil {
		return nil
	}

	msg += ": %w"
	args = append(args, err)
	return fmt.Errorf(msg, args...)
}

// models start

type TgAPIResponse[T any] struct {
	OK               bool   `json:"ok"`
	ErrorDescription string `json:"description"`
	Result           T      `json:"result"`
}

// https://core.telegram.org/bots/api#update
type Update struct {
	UpdateID int64    `json:"update_id"`
	Message  *Message `json:"message,omitempty"`
}

// https://core.telegram.org/bots/api#message, not fully implemented
type Message struct {
	ID                  int64           `json:"message_id"`
	MessageThreadID     int64           `json:"message_thread_id,omitempty"`
	From                User            `json:"from"`
	SenderChat          *Chat           `json:"sender_chat,omitempty"`
	Date                int64           `json:"date"`
	Chat                Chat            `json:"chat"`
	ForwardFrom         *User           `json:"forward_from,omitempty"`
	ForwardFromChat     *Chat           `json:"forward_from_chat,omitempty"`
	ForwardSignature    string          `json:"forward_signature,omitempty"`
	ForwardSenderName   string          `json:"forward_sender_name,omitempty"`
	ForwardDate         int64           `json:"forward_date,omitempty"`
	IsTopicMessage      bool            `json:"is_topic_message,omitempty"`
	IsAutomaticForward  bool            `json:"is_automatic_forward,omitempty"`
	ReplyToMessage      *Message        `json:"reply_to_message,omitempty"`
	ViaBot              *User           `json:"via_bot,omitempty"`
	EditDate            int64           `json:"edit_date,omitempty"`
	HasProtectedContent bool            `json:"has_protected_content,omitempty"`
	MediaGroupID        string          `json:"media_group_id,omitempty"`
	AuthorSignature     string          `json:"author_signature,omitempty"`
	Text                string          `json:"text"`
	Caption             string          `json:"caption,omitempty"`
	Entities            []MessageEntity `json:"entities,omitempty"`
	CaptionEntities     []MessageEntity `json:"caption_entities,omitempty"`
}

type MessageEntity struct {
	Type          string `json:"type"`
	Offset        int64  `json:"offset"`
	Length        int64  `json:"length"`
	URL           string `json:"url,omitempty"`
	User          *User  `json:"user,omitempty"`
	Language      string `json:"language,omitempty"`
	CustomEmojiID string `json:"custom_emoji_id,omitempty"`
}

// https://core.telegram.org/bots/api#user
type User struct {
	ID                    int64  `json:"id"`
	IsBot                 bool   `json:"is_bot,omitempty"`
	IsPremium             bool   `json:"is_premium,omitempty"`
	FirstName             string `json:"first_name,omitempty"`
	LastName              string `json:"last_name,omitempty"`
	Username              string `json:"username,omitempty"`
	LanguageCode          string `json:"language_code,omitempty"`
	CanJoinGroups         bool   `json:"can_join_groups,omitempty"`
	CanReadAllGroupMsgs   bool   `json:"can_read_all_group_messages,omitempty"`
	SupportsInlineQueries bool   `json:"supports_inline_queries,omitempty"`
	AddedToMenu           bool   `json:"is_added_to_attachment_menu,omitempty"`
}

// https://core.telegram.org/bots/api#chat
type Chat struct {
	ID                  int64  `json:"id"`
	Type                string `json:"type,omitempty"`
	Title               string `json:"title,omitempty"`
	Username            string `json:"username,omitempty"`
	FirstName           string `json:"first_name,omitempty"`
	LastName            string `json:"last_name,omitempty"`
	Bio                 string `json:"bio,omitempty"`
	Description         string `json:"description,omitempty"`
	InviteLink          string `json:"invite_link,omitempty"`
	HasPrivateForwards  bool   `json:"has_private_forwards,omitempty"`
	HasRestrictedVoice  bool   `json:"has_restricted_voice_and_video_messages,omitempty"`
	JoinToSendMessages  bool   `json:"join_to_send_messages,omitempty"`
	JoinByRequest       bool   `json:"join_by_request,omitempty"`
	HasProtectedContent bool   `json:"has_protected_content,omitempty"`
	StickerSetName      string `json:"sticker_set_name,omitempty"`
	CanSetStickerSet    bool   `json:"can_set_sticker_set,omitempty"`
	LinkedChatID        int64  `json:"linked_chat_id,omitempty"`
}

// models end
