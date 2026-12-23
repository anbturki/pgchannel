package realtime

import "encoding/json"

// sendRecord is a realtime.send() record: the channel's name
// without the topic prefix, the event, the payload and its privacy, private when absent as
// send()'s own default.
type sendRecord struct {
	Topic   string          `json:"topic"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
	Private *bool           `json:"private"`
}

// broadcastRecord sends a database broadcast: any database role may write such a record with
// pg_logical_emit_message, so its topic, event and payload pass the same rules as a
// socket's broadcast, and a private one reaches only sockets whose grant reads broadcast.
func (f *ChangeFeed) broadcastRecord(content []byte) {
	var record sendRecord
	isRecord := json.Unmarshal(content, &record) == nil && channelName(record.Topic)
	if !isRecord {
		f.logRefusedRecord(codeEventInvalid)
		return
	}
	private := record.Private == nil || *record.Private
	key := ChannelKey{Topic: TopicPrefix + record.Topic, Private: private}
	message, code := f.deps.Settings.admitMessage(key, record.Event, record.Payload)
	if code != "" {
		f.logRefusedRecord(code)
		return
	}
	f.deps.Channels.Publish(key, message.frame(), nil)
}

func (f *ChangeFeed) logRefusedRecord(code string) {
	f.deps.Log.Debug("database broadcast refused", "code", code)
}
