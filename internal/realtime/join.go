package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// JoinFeature answers one key of a join's reply from the join's config. Refusal, when set,
// judges the config alone before the channel is joined; Admit, when set, judges it for the
// caller once the channel's access is granted, its Reply the reply's value under Key and
// its State what Joined is handed; Joined, when set, runs once the reply is queued, with
// the session's lock held, so what it queues on the topic follows the reply; Left, when
// set, runs with the lock held whenever the channel goes (leave, rejoin, a refused grant,
// the socket's end).
type JoinFeature struct {
	Key     string
	Refusal func(config json.RawMessage) string
	Admit   func(ctx context.Context, join FeatureJoin) (FeatureAdmission, string)
	Joined  func(joined JoinedChannel)
	Left    func(session *Session, topic string)
}

// FeatureJoin is a join a feature's Admit judges: the socket's session, the channel's
// topic, the caller and the join's config.
type FeatureJoin struct {
	Session *Session
	Topic   string
	Caller  Caller
	Config  json.RawMessage
}

// FeatureAdmission is what a feature's Admit accepted: the reply's value and its own state.
type FeatureAdmission struct {
	Reply any
	State any
}

// joinPayload is what a join carries.
type joinPayload struct {
	Config      json.RawMessage `json:"config"`
	AccessToken *string         `json:"access_token"`
}

// joinConfig is a join's config: private or public, and the broadcast options, self (the
// sender gets its own messages) and ack (a reply to each send).
type joinConfig struct {
	Private   bool `json:"private"`
	Broadcast struct {
		Self bool `json:"self"`
		Ack  bool `json:"ack"`
	} `json:"broadcast"`
}

// join admits a topic once its name, the socket's channel cap, the end user's token and the
// channel's access all allow it; access is judged before the channel counts as joined. A
// second join of a joined topic closes the first, as a Phoenix channel's duplicate join does.
func (s *Session) join(ctx context.Context, in Frame) {
	name, prefixed := strings.CutPrefix(in.Topic, TopicPrefix)
	if !prefixed || !channelName(name) {
		s.send(refuse(in, codeTopicInvalid))
		return
	}
	payload, config, err := joinPayloadOf(in.Payload)
	if err != nil {
		s.send(refuse(in, codeEventInvalid))
		return
	}
	if code := s.featureRefusal(payload.Config); code != "" {
		s.send(refuse(in, code))
		return
	}
	grant, code := s.admitJoin(ctx, joinTarget{topic: in.Topic, name: name}, payload, config)
	if code != "" {
		s.send(refuse(in, code))
		return
	}
	admitted, code := s.featuresAdmit(ctx, in.Topic, payload.Config)
	if code != "" {
		s.send(refuse(in, code))
		return
	}
	joined := &channel{
		joinRef: in.JoinRef, grant: grant, private: config.Private, self: config.Broadcast.Self, ack: config.Broadcast.Ack,
	}
	s.commitJoin(in, joined, payload.Config, admitted)
}

// joinTarget is a topic being joined and its name, the topic without TopicPrefix.
type joinTarget struct {
	topic string
	name  string
}

// admitJoin is the join's refusal code, "" when admitted, and what the caller may do there.
// Every join spends one of the socket's messages, and a private join one of its
// MaxPrivateJoinsPerSecond too, before its token or policies are read, so one socket cannot
// turn joins (or leave and rejoin) into a flood of policy checks.
func (s *Session) admitJoin(ctx context.Context, joining joinTarget, payload joinPayload, config joinConfig) (Grant, string) {
	if s.isFull(joining.topic) {
		return Grant{}, codeTooManyChannels
	}
	if !config.Private && !s.deps.Settings.AllowPublicChannels {
		return Grant{}, codePublicNotAllowed
	}
	if !s.takeSend() || !s.takeShared(rateJoins) {
		return Grant{}, codeTooManyJoins
	}
	if config.Private && !s.takeJoin() {
		return Grant{}, codeTooManyJoins
	}
	if payload.AccessToken != nil {
		previous := s.currentUser()
		if code := s.authenticate(ctx, *payload.AccessToken); code != "" {
			return Grant{}, code
		}
		// The new token keeps the socket open longer, so the channels it already holds are
		// judged under it too.
		if hasNewClaims(previous, s.currentUser()) {
			s.regrant(ctx)
		}
	}
	if s.userExpired() {
		return Grant{}, codeTokenExpired
	}
	return readableGrant(ctx, s.grantRequest(joining.name, config.Private))
}

func (s *Session) takeJoin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.joins.take(s.deps.Now(), 1)
}

// readableGrant is ChannelGrant for a join: a channel is joined only where the caller may
// read at least one extension.
func readableGrant(ctx context.Context, request GrantRequest) (Grant, string) {
	grant, code := ChannelGrant(ctx, request)
	if code == "" && !grant.Readable() {
		return Grant{}, codeChannelAccessDenied
	}
	return grant, code
}

// Caller is who acts on a channel: whether with a secret key, and the end user a verified
// token names, nil for a key alone.
type Caller struct {
	Server bool
	User   *User
}

// GrantRequest asks what Caller may do on the channel called Name (its topic without
// TopicPrefix), private or public, its policies read through Access.
type GrantRequest struct {
	Access  ChannelAccess
	Caller  Caller
	Name    string
	Private bool
	// AllowPublic is whether the server serves public channels.
	AllowPublic bool
}

// ChannelGrant is what the caller may do on the channel, or the refusal code: on a public
// channel everything, only while the server allows them; on a private one what its
// policies say, a secret key bound by none.
func ChannelGrant(ctx context.Context, request GrantRequest) (Grant, string) {
	caller := request.Caller
	if !request.Private {
		return publicGrant(request.AllowPublic)
	}
	if caller.Server {
		return Grant{Read: Extensions, Write: Extensions}, ""
	}
	access := AccessRequest{Topic: request.Name, Role: RoleAnon, User: caller.User}
	if access.User != nil {
		access.Role = RoleAuthenticated
	}
	grant, err := request.Access.Check(ctx, access)
	if err != nil {
		return Grant{}, codeUnavailable
	}
	return grant, ""
}

func publicGrant(allowed bool) (Grant, string) {
	if !allowed {
		return Grant{}, codePublicNotAllowed
	}
	return Grant{Read: Extensions, Write: Extensions}, ""
}

func (s *Session) grantRequest(name string, private bool) GrantRequest {
	return GrantRequest{
		Access: s.deps.Access, Caller: s.caller(), Name: name, Private: private,
		AllowPublic: s.deps.Settings.AllowPublicChannels,
	}
}

func (s *Session) caller() Caller {
	return Caller{Server: s.deps.Server, User: s.currentUser()}
}

// isFull: one more channel would pass the socket's cap; a rejoin replaces its own.
func (s *Session) isFull(topic string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, rejoin := s.channels[topic]
	return !rejoin && int64(len(s.channels)) >= s.deps.Settings.MaxChannelsPerConnection
}

func (s *Session) commitJoin(in Frame, joined *channel, config json.RawMessage, admitted map[string]FeatureAdmission) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous := s.channels[in.Topic]; previous != nil {
		if !s.enqueue(closeOf(in.Topic, previous.joinRef)) {
			return
		}
		s.removeChannel(in.Topic, previous)
	}
	s.channels[in.Topic] = joined
	s.deps.Channels.subscribe(keyOf(in.Topic, joined), s)
	if s.enqueue(replyTo(in, ReplyOK, joinResponse(admitted))) {
		s.featuresJoined(in.Topic, joined, config, admitted)
	}
}

func joinResponse(admitted map[string]FeatureAdmission) map[string]any {
	response := make(map[string]any, len(admitted))
	for key, admission := range admitted {
		response[key] = admission.Reply
	}
	return response
}

var errNotAnObject = errors.New("realtime: a join payload is a JSON object")

func joinPayloadOf(raw json.RawMessage) (joinPayload, joinConfig, error) {
	var payload joinPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return joinPayload{}, joinConfig{}, err
	}
	var config joinConfig
	if len(payload.Config) == 0 || string(payload.Config) == "null" {
		return payload, config, nil
	}
	if err := json.Unmarshal(payload.Config, &config); err != nil {
		return joinPayload{}, joinConfig{}, errNotAnObject
	}
	return payload, config, nil
}

func accessTokenOf(raw json.RawMessage) (string, error) {
	var payload joinPayload
	if err := json.Unmarshal(raw, &payload); err != nil || payload.AccessToken == nil {
		return "", errNotAnObject
	}
	return *payload.AccessToken, nil
}

// authenticate verifies token and makes its user the socket's: a socket's tokens all name
// one user, so a token of another user is refused. It returns the refusal code, "" when taken.
func (s *Session) authenticate(ctx context.Context, token string) string {
	now := s.deps.Now()
	user, err := s.deps.Tokens.Verify(ctx, token, now)
	if err != nil {
		return TokenRefusal(err)
	}
	return s.takeUser(user, now)
}

// TokenRefusal is the refusal code of a user token UserTokens did not take.
func TokenRefusal(err error) string {
	switch {
	case errors.Is(err, ErrTokenExpired):
		return codeTokenExpired
	case errors.Is(err, ErrTokensUnavailable):
		return codeUnavailable
	}
	return codeUserTokenInvalid
}

func (s *Session) takeUser(user User, now time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.user != nil && s.user.Subject != user.Subject {
		return codeUserTokenInvalid
	}
	s.user = &user
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.expiry = time.AfterFunc(user.ExpiresAt.Sub(now), func() { s.Close(CloseTokenExpired) })
	return ""
}

func (s *Session) currentUser() *User {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.user
}

func hasNewClaims(previous, current *User) bool {
	return previous == nil || !bytes.Equal(previous.Claims, current.Claims)
}

func (s *Session) userExpired() bool {
	user := s.currentUser()
	return user != nil && !s.deps.Now().Before(user.ExpiresAt)
}
