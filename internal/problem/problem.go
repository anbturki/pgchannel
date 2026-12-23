// Package problem holds the server's refusals: each code's HTTP status and public wording,
// sent as an RFC 9457 problem document.
package problem

import (
	"encoding/json"
	"net/http"
)

const contentType = "application/problem+json"

// Document is one problem body. It has no type, so its title is the status phrase (RFC 9457
// section 4.2.1); Code is what a program reads.
type Document struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
	Code   string `json:"code"`
}

type refusal struct {
	status int
	detail string
}

const codeInternal = "internal"

var refusals = map[string]refusal{
	codeInternal:                      {500, "Something went wrong."},
	"bad_request":                     {400, "The request could not be understood."},
	"not_found":                       {404, "The requested resource was not found."},
	"method_not_allowed":              {405, "This method is not allowed on this resource."},
	"unavailable":                     {503, "The service is temporarily unavailable."},
	"request_body_too_large":          {413, "The request body is too large."},
	"api_key_required":                {401, "This request needs an API key."},
	"api_key_invalid":                 {401, "The API key is not valid."},
	"api_key_in_url":                  {400, "An API key must not be sent in the URL. Send it in the apikey header."},
	"user_token_invalid":              {401, "The user token is not valid."},
	"cors_origin_not_allowed":         {403, "This origin is not allowed."},
	"idempotency_key_invalid":         {400, "The Idempotency-Key must be 1 to 255 letters, digits, hyphens or underscores."},
	"idempotency_key_reused":          {422, "This Idempotency-Key was already used with another request body."},
	"idempotency_request_in_progress": {409, "A request with this Idempotency-Key is still in progress."},

	"realtime_too_many_connections":          {429, "Too many connections are open. Try again later."},
	"realtime_too_many_channels":             {429, "This connection has joined as many channels as it may."},
	"realtime_too_many_change_subscriptions": {429, "This connection has as many change subscriptions as it may."},
	"realtime_too_many_joins":                {429, "Too many channels were joined in a short time. Try again shortly."},
	"realtime_too_many_messages":             {429, "Too many messages were sent in a short time. Try again shortly."},
	"realtime_too_many_presence_events":      {429, "Too many presence updates were sent in a short time. Try again shortly."},
	"realtime_payload_too_large":             {413, "The payload is too large."},
	"realtime_topic_invalid":                 {422, "The channel name is not valid."},
	"realtime_filter_invalid":                {422, "The change subscription is not valid. Check its event, table, filter and columns."},
	"realtime_table_not_published":           {422, "The table does not exist or its changes are not published."},
	"realtime_public_channels_not_allowed":   {403, "Public channels are not allowed. Join the channel as private."},
	"realtime_channel_access_denied":         {403, "The policies do not allow this on the channel."},
	"realtime_version_unsupported":           {400, "This protocol version is not supported."},
	"realtime_channel_not_joined":            {409, "Join the channel before sending on it."},
	"realtime_event_invalid":                 {400, "The event is unknown or its payload is not valid."},
	"realtime_token_expired":                 {401, "The user token has expired."},
	"realtime_upgrade_required":              {426, "This path serves WebSocket connections only."},
	"realtime_broadcast_event_invalid":       {422, "The broadcast event name is empty, too long or holds control characters."},
	"realtime_broadcast_batch_too_large":     {413, "The request holds too many messages."},
	"realtime_changes_missed":                {409, "Some changes were not delivered. Fetch the data again."},
	"realtime_changes_unavailable":           {503, "Database changes are not available right now."},
}

// DocumentOf is code's problem; a code the table lacks answers as internal.
func DocumentOf(code string) Document {
	known, found := refusals[code]
	if !found {
		code = codeInternal
		known = refusals[code]
	}
	return Document{Title: http.StatusText(known.status), Status: known.status, Detail: known.detail, Code: code}
}

// Write answers code's problem; headers the caller set before stay.
func Write(w http.ResponseWriter, code string) {
	document := DocumentOf(code)
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(document.Status)
	_ = json.NewEncoder(w).Encode(document)
}
